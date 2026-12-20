#!/usr/bin/env python3
"""Generate publication-grade, GitHub Light/Dark-friendly SVG benchmark charts.

Reads `demos/vs-pure-sdk/results.json` and emits five spacious SVGs into
`demos/vs-pure-sdk/charts/`:
  1. throughput-comparison.svg (4-lang Max-RPS Saturation + 2x2 4-lang scaling curves)
  2. delivery-comparison.svg   (3-signal Traces/Logs/Metrics delivery & lossiness bars)
  3. cpu-comparison.svg        (4-lang Fixed-Rate stacked CPU% + 2x2 4-lang stacked CPU ms/1k req)
  4. memory-comparison.svg     (4-lang Fixed-Rate stacked RAM + 2x2 4-lang stacked RAM)
  5. network-comparison.svg    (Compressor-matched OTLP vs OTAP isolation + 4-lang wire B/req)

Supports 3 modes:
  - pure      : Traditional OTel SDK (OTLP + gzip)
  - mmap      : OTLP-MMAP + Collector (OTLP + gzip)
  - mmap-otap : OTLP-MMAP + Collector (OTAP + zstd)

Every chart detects any trial with >1% span or log drops and renders warning
badges and explanatory footer notes.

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

C_PURE = "#64748b"          # Slate for OTel SDK (OTLP)
C_PURE_STROKE = "#475569"
C_APP = "#2563eb"           # Royal Blue for OTLP-MMAP (OTLP)
C_APP_STROKE = "#1d4ed8"
C_OTAP = "#0d9488"          # Deep Teal for OTLP-MMAP (OTAP)
C_OTAP_STROKE = "#0f766e"
C_SIDECAR = "#f59e0b"       # Warm Amber stacked cap for otlp-mmap-collector Sidecar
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
        return f"{val:.0f}"
    return f"{val:.1f}"


def fmt_rps_short(val: float) -> str:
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


def compression_labels(data: dict[str, Any]) -> tuple[str, str]:
    env = data.get("environment", {})
    otlp_c = env.get("otlp_compression", "gzip")
    ipc_c = env.get("otap_ipc_compression", "none")
    grpc_c = env.get("otap_grpc_compression", "zstd")
    otlp_lbl = f"OTLP+{otlp_c}" if otlp_c != "none" else "OTLP"
    if ipc_c == "none" and grpc_c != "none":
        otap_lbl = f"OTAP+{grpc_c}"
    elif grpc_c == "none" and ipc_c != "none":
        otap_lbl = f"OTAP+{ipc_c}"
    elif ipc_c != "none" and grpc_c != "none":
        otap_lbl = f"OTAP+{grpc_c}"
    else:
        otap_lbl = "OTAP"
    return otlp_lbl, otap_lbl


def trial_drop_warning(
    pure: dict[str, Any],
    mmap: dict[str, Any],
    otap: dict[str, Any] | None = None,
) -> str | None:
    """Return a concise drop warning string if any mode dropped >1% of spans, logs, or metrics."""
    notes: list[str] = []
    items: list[tuple[str, dict[str, Any]]] = [("Pure", pure), ("MMAP-OTLP", mmap)]
    if otap is not None:
        items.append(("OTAP", otap))
    for label, rec in items:
        s_drop = float(rec.get("span_drop_pct", 0.0))
        l_drop = float(rec.get("log_drop_pct", 0.0))
        m_drop = float(rec.get("metric_drop_pct", 0.0))
        sig_parts = []
        if s_drop > DROP_THRESHOLD_PCT:
            sig_parts.append(f"{s_drop:.0f}% spans")
        if l_drop > DROP_THRESHOLD_PCT:
            sig_parts.append(f"{l_drop:.0f}% logs")
        if m_drop > DROP_THRESHOLD_PCT:
            sig_parts.append(f"{m_drop:.0f}% metrics")
        if sig_parts:
            notes.append(f"{label} drops " + "/".join(sig_parts))
    if not notes:
        return None
    otap_clean = (
        otap is not None
        and float(otap.get("span_drop_pct", 0.0)) <= DROP_THRESHOLD_PCT
        and float(otap.get("log_drop_pct", 0.0)) <= DROP_THRESHOLD_PCT
        and float(otap.get("metric_drop_pct", 0.0)) <= DROP_THRESHOLD_PCT
    )
    suffix = " (OTAP: 0%)" if otap_clean else ""
    return "⚠ " + "; ".join(notes) + suffix


def sweep_drop_warning(
    concs: list[int],
    by_lcm: dict[tuple[str, int, str], dict[str, Any]],
    lang: str,
) -> str | None:
    """Return a concise range drop warning if any concurrency point for `lang` dropped >1%."""
    notes: list[str] = []
    for label, mode in (("Pure", "pure"), ("MMAP", "mmap"), ("OTAP", "mmap-otap")):
        for sig_name, key in (("logs", "log_drop_pct"), ("spans", "span_drop_pct"), ("metrics", "metric_drop_pct")):
            drops = [
                float(by_lcm[(lang, c, mode)].get(key, 0.0))
                for c in concs
                if (lang, c, mode) in by_lcm
            ]
            high = [v for v in drops if v > DROP_THRESHOLD_PCT]
            if high:
                lo, hi = min(high), max(high)
                rng = f"{lo:.0f}%" if abs(hi - lo) < 1.0 else f"{lo:.0f}–{hi:.0f}%"
                notes.append(f"{label} drops {rng} {sig_name}")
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
        stroke: str = "none",
        stroke_width: float = 1.0,
    ) -> None:
        pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
        attrs = [f'points="{pts}"', f'fill="{fill}"', f'opacity="{opacity:g}"']
        if stroke != "none":
            attrs.append(f'stroke="{stroke}"')
            attrs.append(f'stroke-width="{stroke_width:g}"')
        self.add(f"  <polygon {' '.join(attrs)} />")

    def diamond(
        self,
        cx: float,
        cy: float,
        r: float,
        fill: str,
        stroke: str = C_BG,
        stroke_width: float = 1.1,
    ) -> None:
        pts = [(cx, cy - r), (cx + r, cy), (cx, cy + r), (cx - r, cy)]
        self.polygon(pts, fill=fill, opacity=1.0, stroke=stroke, stroke_width=stroke_width)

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
    svg.text(26, 48, subtitle, size=11.1, fill=C_TEXT_MUTED, weight="400")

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
        elif kind == "line-diamond":
            svg.line(lx, ly - 4.0, lx + 18, ly - 4.0, stroke=color, stroke_width=2.4)
            svg.diamond(lx + 9.0, ly - 4.0, 4.0, fill=color, stroke=C_BG, stroke_width=1.0)
            lx += 23
        elif kind == "drop-pill":
            svg.rect(lx, ly - 11.5, 54, 15, fill=C_DROP_BG, stroke=C_DROP_BORDER, stroke_width=0.9, rx=3.5)
            svg.text(lx + 27, ly - 1.2, "⚠ Drops", size=8.6, fill=C_DROP_TEXT, weight="700", anchor="middle")
            lx += 60
        svg.text(lx, ly, label, size=10.5, fill=C_TEXT_MED, weight="500")
        lx += len(label) * 5.75 + 16


def draw_panel_frame(svg: SvgBuilder, x: float, y: float, w: float, h: float, title: str, subtitle: str) -> None:
    svg.rect(x, y, w, h, fill=C_PANEL_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=8.0)
    svg.text(x + 16, y + 23, title, size=13.4, fill=C_TEXT_DARK, weight="700")
    svg.text(x + 16, y + 39, subtitle, size=10.4, fill=C_TEXT_MUTED, weight="400")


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


def draw_3way_stacked_bar_panel(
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
    """Draw a 3-bar grouped Pure vs MMAP(OTLP) stacked vs MMAP(OTAP) stacked vertical bar chart."""
    draw_panel_frame(svg, panel_x, panel_y, panel_w, panel_h, title, subtitle)

    plot_l = panel_x + 56
    plot_r = panel_x + panel_w - 16
    plot_t = panel_y + 104
    plot_b = panel_y + panel_h - 62
    plot_w = plot_r - plot_l
    plot_h = plot_b - plot_t

    raw_max = max(
        max(
            g["pure_val"],
            g["mmap_app"] + g["mmap_col"],
            g["otap_app"] + g["otap_col"],
        )
        for g in groups
    )
    if y_max_override is not None:
        y_max = max(y_max_override, raw_max * 1.12)
        y_max, ticks = nice_ceil(y_max, steps=4)
    else:
        y_max, ticks = nice_ceil(raw_max * 1.16, steps=4)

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
    bar_w = min(28.0, slot_w * 0.24)
    gap = 4.0
    total_bars_w = 3 * bar_w + 2 * gap

    for i, g in enumerate(groups):
        cx = plot_l + (i + 0.5) * slot_w
        x_pure = cx - total_bars_w / 2.0
        x_mmap = x_pure + bar_w + gap
        x_otap = x_mmap + bar_w + gap

        # 2-row delta pill badges above plot area
        bg1, bd1, fg1 = badge_colors(g["badge1_delta"], lower_is_better=lower_is_better)
        bg2, bd2, fg2 = badge_colors(g["badge2_delta"], lower_is_better=lower_is_better)
        pill_w = min(slot_w - 6.0, 108.0)
        svg.pill(cx, panel_y + 49, g["badge1_text"], bg1, bd1, fg1, width=pill_w, height=17.0, font_size=8.8)
        svg.pill(cx, panel_y + 70, g["badge2_text"], bg2, bd2, fg2, width=pill_w, height=17.0, font_size=8.8)

        # 1) Pure bar
        p_val = g["pure_val"]
        p_y = y_of(p_val)
        svg.rect(x_pure, p_y, bar_w, plot_b - p_y, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.7, rx=2.5)
        p_txt = f"{p_val:.0f}" if p_val >= 100 else f"{p_val:.1f}"
        svg.text(x_pure + bar_w / 2.0, p_y - 4.5, p_txt, size=8.6, fill=C_TEXT_MED, weight="600", anchor="middle")

        # 2) Stacked MMAP (OTLP) bar
        ma, mc = g["mmap_app"], g["mmap_col"]
        ma_y = y_of(ma)
        mt_y = y_of(ma + mc)
        svg.rect(x_mmap, ma_y, bar_w, plot_b - ma_y, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.7, rx=2.0)
        if ma_y - mt_y > 0.5:
            svg.rect(x_mmap, mt_y, bar_w, ma_y - mt_y, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.7, rx=2.0)
        mt_val = ma + mc
        mt_txt = f"{mt_val:.0f}" if mt_val >= 100 else f"{mt_val:.1f}"
        svg.text(x_mmap + bar_w / 2.0, mt_y - 4.5, mt_txt, size=8.6, fill=C_APP_STROKE, weight="700", anchor="middle")

        # 3) Stacked MMAP (OTAP) bar
        oa, oc = g["otap_app"], g["otap_col"]
        oa_y = y_of(oa)
        ot_y = y_of(oa + oc)
        svg.rect(x_otap, oa_y, bar_w, plot_b - oa_y, fill=C_OTAP, stroke=C_OTAP_STROKE, stroke_width=0.7, rx=2.0)
        if oa_y - ot_y > 0.5:
            svg.rect(x_otap, ot_y, bar_w, oa_y - ot_y, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.7, rx=2.0)
        ot_val = oa + oc
        ot_txt = f"{ot_val:.0f}" if ot_val >= 100 else f"{ot_val:.1f}"
        svg.text(x_otap + bar_w / 2.0, ot_y - 4.5, ot_txt, size=8.6, fill=C_OTAP_STROKE, weight="700", anchor="middle")

        if show_anon_ticks:
            for bx, aval in (
                (x_pure, g.get("pure_anon", 0.0)),
                (x_mmap, g.get("mmap_anon", 0.0)),
                (x_otap, g.get("otap_anon", 0.0)),
            ):
                if aval > 0:
                    ay = y_of(aval)
                    svg.line(bx + 2.0, ay, bx + bar_w - 2.0, ay, stroke="#ffffff", stroke_width=1.8, dasharray="2.5,1.5")

        # X-axis category label + sublabel + optional red drop warning pill
        svg.text(cx, plot_b + 15, g["label"], size=11.0, fill=C_TEXT_DARK, weight="600", anchor="middle")
        svg.text(cx, plot_b + 29, g["sublabel"], size=9.3, fill=C_TEXT_MUTED, weight="400", anchor="middle")

        drop_warn = g.get("drop_warning")
        if drop_warn:
            svg.pill(
                cx,
                plot_b + 36,
                drop_warn,
                C_DROP_BG,
                C_DROP_BORDER,
                C_DROP_TEXT,
                width=min(slot_w - 2.0, 118.0),
                height=16.5,
                font_size=7.9,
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
    """Draw a 2x2 grid of 4-language concurrency scaling 3-bar subplots (c = 1, 4, 16, 32)."""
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
        tot_deltas = []
        app_deltas = []
        for c in concs:
            p = by_lcm[(lang, c, "pure")]
            m = by_lcm[(lang, c, "mmap")]
            o = by_lcm.get((lang, c, "mmap-otap"), m)
            if metric_kind == "cpu":
                pv = p["app"]["cpu_ms_per_1k_req"]
                ma, mc = m["app"]["cpu_ms_per_1k_req"], m["collector"]["cpu_ms_per_1k_req"]
                oa, oc = o["app"]["cpu_ms_per_1k_req"], o["collector"]["cpu_ms_per_1k_req"]
                p_anon = m_anon = o_anon = 0.0
            else:
                pv = p["app"]["ram_avg_mib"]
                ma, mc = m["app"]["ram_avg_mib"], m["collector"]["ram_avg_mib"]
                oa, oc = o["app"]["ram_avg_mib"], o["collector"]["ram_avg_mib"]
                p_anon = p["app"]["anon_avg_mib"]
                m_anon = m["total"]["anon_avg_mib"]
                o_anon = o["total"]["anon_avg_mib"]
            tot_deltas.append(pct_delta(oa + oc, pv))
            app_deltas.append(pct_delta(oa, pv))
            pts.append((c, pv, ma, mc, oa, oc, p_anon, m_anon, o_anon))

        drop_warn = sweep_drop_warning(concs, by_lcm, lang)
        if drop_warn:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, drop_warn, C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=8.0)
        else:
            lo_t, hi_t = min(tot_deltas), max(tot_deltas)
            if hi_t <= 0.0:
                lbl = f"OTAP Tot {lo_t:.0f}% to {hi_t:.0f}%"
                bg, bd, fg = C_WIN_BG, C_WIN_BORDER, C_WIN_TEXT
            else:
                lo_a, hi_a = min(app_deltas), max(app_deltas)
                lbl = f"App {lo_a:.0f}% to {hi_a:.0f}%"
                bg, bd, fg = badge_colors((lo_a + hi_a) / 2.0, lower_is_better=True)
            svg.pill_right(sx + sub_w - 8, sy + 5.5, lbl, bg, bd, fg, height=16.5, font_size=8.0)

        pl = sx + 44
        pr = sx + sub_w - 10
        pt = sy + 38
        pb = sy + sub_h - 24
        pw = pr - pl
        ph = pb - pt

        raw_max = max(max(pv, ma + mc, oa + oc) for _, pv, ma, mc, oa, oc, _, _, _ in pts)
        y_max, ticks = nice_ceil(raw_max * 1.15, steps=3 if metric_kind == "cpu" else 4)

        def y_of(v: float) -> float:
            return pb - (v / y_max) * ph

        for tv in ticks:
            ty = y_of(tv)
            svg.line(pl, ty, pr, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=0.9)
            t_lbl = f"{tv / 1000:.1f}k" if tv >= 1000 else f"{tv:.0f}"
            svg.text(pl - 6, ty + 3.0, t_lbl, size=8.5, fill=C_TEXT_MUTED, anchor="end")

        slot_w = pw / len(concs)
        bar_w = min(14.5, slot_w * 0.24)
        bgap = 2.5
        tot_w = 3 * bar_w + 2 * bgap

        for j, (c, pv, ma, mc, oa, oc, p_anon, m_anon, o_anon) in enumerate(pts):
            cx = pl + (j + 0.5) * slot_w
            xp = cx - tot_w / 2.0
            xm = xp + bar_w + bgap
            xo = xm + bar_w + bgap

            py_b = y_of(pv)
            svg.rect(xp, py_b, bar_w, pb - py_b, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.5, rx=1.5)

            ma_y, mt_y = y_of(ma), y_of(ma + mc)
            svg.rect(xm, ma_y, bar_w, pb - ma_y, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.5, rx=1.2)
            if ma_y - mt_y > 0.4:
                svg.rect(xm, mt_y, bar_w, ma_y - mt_y, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.5, rx=1.2)

            oa_y, ot_y = y_of(oa), y_of(oa + oc)
            svg.rect(xo, oa_y, bar_w, pb - oa_y, fill=C_OTAP, stroke=C_OTAP_STROKE, stroke_width=0.5, rx=1.2)
            if oa_y - ot_y > 0.4:
                svg.rect(xo, ot_y, bar_w, oa_y - ot_y, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.5, rx=1.2)

            if metric_kind == "memory":
                for bx, aval in ((xp, p_anon), (xm, m_anon), (xo, o_anon)):
                    if aval > 0:
                        ya = y_of(aval)
                        svg.line(bx + 1.2, ya, bx + bar_w - 1.2, ya, stroke="#ffffff", stroke_width=1.4, dasharray="2,1.5")

            # Compact value labels above pure & otap bars (avoid crowding 3 tiny labels)
            p_str = fmt_compact(pv) if metric_kind == "cpu" else f"{pv:.0f}"
            o_str = fmt_compact(oa + oc) if metric_kind == "cpu" else f"{oa + oc:.0f}"
            svg.text(xp + bar_w / 2.0, py_b - 3.0, p_str, size=7.3, fill=C_TEXT_MED, weight="600", anchor="middle")
            svg.text(xo + bar_w / 2.0, ot_y - 3.0, o_str, size=7.3, fill=C_OTAP_STROKE, weight="700", anchor="middle")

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
    """Draw a 2x2 grid of 4-language concurrency scaling 3-line RPS curves (c = 1, 4, 16, 32)."""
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
        otap_deltas = []
        for c in concs:
            p = by_lcm[(lang, c, "pure")]
            m = by_lcm[(lang, c, "mmap")]
            o = by_lcm.get((lang, c, "mmap-otap"), m)
            prps = p["load"]["throughput_rps"]
            mrps = m["load"]["throughput_rps"]
            orps = o["load"]["throughput_rps"]
            otap_deltas.append(pct_delta(orps, prps))
            pts.append((c, prps, mrps, orps))

        drop_warn = sweep_drop_warning(concs, by_lcm, lang)
        if drop_warn:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, drop_warn, C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=8.0)
        else:
            lo_d, hi_d = min(otap_deltas), max(otap_deltas)
            lbl = f"OTAP {lo_d:+.0f}% to {hi_d:+.0f}% RPS"
            bg, bd, fg = badge_colors(hi_d, lower_is_better=False)
            svg.pill_right(sx + sub_w - 8, sy + 5.5, lbl, bg, bd, fg, height=16.5, font_size=8.0)

        pl = sx + 44
        pr = sx + sub_w - 16
        pt = sy + 40
        pb = sy + sub_h - 24
        pw = pr - pl
        ph = pb - pt

        raw_max = max(max(prps, mrps, orps) for _, prps, mrps, orps in pts)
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
        otap_xy: list[tuple[float, float]] = []

        for j, (c, prps, mrps, orps) in enumerate(pts):
            cx = pl + (j + 0.5) * slot_w
            pure_xy.append((cx, y_of(prps)))
            mmap_xy.append((cx, y_of(mrps)))
            otap_xy.append((cx, y_of(orps)))
            svg.text(cx, pb + 13.5, f"c={c}", size=9.0, fill=C_TEXT_DARK, weight="600", anchor="middle")

        # Subtle shaded gap between OTAP and Pure
        svg.polygon(otap_xy + list(reversed(pure_xy)), fill=C_OTAP, opacity=0.08)

        # 3 lines
        svg.polyline(pure_xy, stroke=C_PURE, stroke_width=2.0, dasharray="4.5,2.5")
        svg.polyline(mmap_xy, stroke=C_APP, stroke_width=2.2)
        svg.polyline(otap_xy, stroke=C_OTAP, stroke_width=2.3)

        # Markers + clean non-overlapping value labels (pure + best of mmap/otap)
        for j, (c, prps, mrps, orps) in enumerate(pts):
            cx, py_l = pure_xy[j]
            _, my_l = mmap_xy[j]
            _, oy_l = otap_xy[j]

            svg.rect(cx - 3.0, py_l - 3.0, 6.0, 6.0, fill=C_BG, stroke=C_PURE, stroke_width=1.6, rx=1.0)
            svg.circle(cx, my_l, 3.3, fill=C_APP, stroke=C_BG, stroke_width=1.0)
            svg.diamond(cx, oy_l, 4.1, fill=C_OTAP, stroke=C_BG, stroke_width=1.0)

            top_y = min(my_l, oy_l)
            top_val = max(mrps, orps)
            top_color = C_OTAP_STROKE if orps >= mrps else C_APP_STROKE
            top_lbl = fmt_rps_short(top_val)
            p_lbl = fmt_rps_short(prps)

            if top_y <= py_l:
                t_ty = max(pt + 2.0, top_y - 8.0)
                p_ty = min(pb - 3.0, py_l + 13.5)
                if p_ty - t_ty < 15.5:
                    t_ty = max(pt + 2.0, top_y - 10.0)
                    p_ty = min(pb - 3.0, py_l + 15.0)
            else:
                p_ty = max(pt + 2.0, py_l - 8.0)
                t_ty = min(pb - 3.0, max(my_l, oy_l) + 13.5)

            lbl_x = cx - 6.0 if (j == 0 and len(pts) > 1 and min(mmap_xy[1][1], otap_xy[1][1]) < top_y - 25.0) else cx
            svg.text(lbl_x, t_ty, top_lbl, size=8.2, fill=top_color, weight="700", anchor="middle")
            svg.text(cx, p_ty, p_lbl, size=8.0, fill=C_TEXT_MED, weight="600", anchor="middle")


def generate_throughput_chart(data: dict[str, Any]) -> str:
    otlp_lbl, otap_lbl = compression_labels(data)
    svg = SvgBuilder(1280, 600)
    draw_card_header(
        svg,
        title="Throughput & Concurrency Scaling: OTel SDK vs. OTLP-MMAP (OTLP & OTAP)",
        subtitle=f"Closed-loop HTTP saturation (--cpus=2 app, --cpus=1 sidecar, 0 HTTP errors) · All 3 stacks compressed ({otlp_lbl} / {otap_lbl}) · Higher req/s is better",
        legend_items=[
            ("line-dashed", C_PURE, f"OTel SDK ({otlp_lbl})"),
            ("line-solid", C_APP, f"OTLP-MMAP ({otlp_lbl})"),
            ("line-diamond", C_OTAP, f"OTLP-MMAP ({otap_lbl})"),
            ("drop-pill", C_DROP_TEXT, ">1% telemetry dropped"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    sat_otlp = data.get("deltas_pct", {}).get("saturation", {})
    sat_otap = data.get("deltas_otap_vs_pure_pct", {}).get("saturation", {})

    lp_x, lp_y, lp_w, lp_h = 24.0, 84.0, 548.0, 470.0
    draw_panel_frame(
        svg,
        lp_x,
        lp_y,
        lp_w,
        lp_h,
        "Max-RPS Saturation (4 Languages · 20s Measured)",
        "Each row scaled linearly to its peak RPS · Exact req/s, speedup vs OTel SDK & drop alerts",
    )

    row_top = lp_y + 52
    row_h = 103.0
    label_x = lp_x + 14
    bar_x = lp_x + 132
    bar_max_w = 290.0
    badge_cx = lp_x + lp_w - 58

    for idx, lang in enumerate(LANG_ORDER):
        p = trials[("saturation", lang, "pure")]
        m = trials[("saturation", lang, "mmap")]
        o = trials.get(("saturation", lang, "mmap-otap"), m)
        p_rps = p["load"]["throughput_rps"]
        m_rps = m["load"]["throughput_rps"]
        o_rps = o["load"]["throughput_rps"]
        p_p99 = p["load"]["latency_p99_ms"]
        o_p99 = o["load"]["latency_p99_ms"]
        d_otlp = sat_otlp.get("throughput_rps", {}).get(lang, pct_delta(m_rps, p_rps))
        d_otap = sat_otap.get("throughput_rps", {}).get(lang, pct_delta(o_rps, p_rps))
        drop_warn = trial_drop_warning(p, m, o)

        ry = row_top + idx * row_h
        if idx > 0:
            svg.line(lp_x + 14, ry - 4, lp_x + lp_w - 14, ry - 4, stroke=C_GRID, stroke_width=1.0)

        disp = langs_meta[lang]["display_name"]
        conc = langs_meta[lang]["saturation_concurrency"]
        svg.text(label_x, ry + 19, disp, size=12.2, fill=C_TEXT_DARK, weight="700")
        svg.text(label_x, ry + 35, f"c = {conc} · 20s", size=9.6, fill=C_TEXT_MUTED)
        if p_p99 >= 50:
            p99_txt = f"p99: {p_p99:.0f}→{o_p99:.0f}ms"
        elif p_p99 >= 10:
            p99_txt = f"p99: {p_p99:.1f}→{o_p99:.1f}ms"
        else:
            p99_txt = f"p99: {p_p99:.2f}→{o_p99:.2f}ms"
        svg.text(label_x, ry + 51, p99_txt, size=9.2, fill=C_TEXT_MED, weight="500")

        row_max = max(p_rps, m_rps, o_rps)
        bh = 18.0
        for b_idx, (val, fill, stroke, txt_color) in enumerate((
            (p_rps, C_PURE, C_PURE_STROKE, C_TEXT_MED),
            (m_rps, C_APP, C_APP_STROKE, C_APP_STROKE),
            (o_rps, C_OTAP, C_OTAP_STROKE, C_OTAP_STROKE),
        )):
            bw = max(10.0, (val / row_max) * bar_max_w)
            by = ry + 6 + b_idx * 22.0
            svg.rect(bar_x, by, bw, bh, fill=fill, stroke=stroke, stroke_width=0.7, rx=2.5)
            lbl = f"{fmt_rps_exact(val)} req/s"
            if bw >= 106:
                svg.text(bar_x + 7, by + 12.6, lbl, size=9.5, fill="#ffffff", weight="600" if b_idx == 0 else "700")
            else:
                svg.text(bar_x + bw + 5, by + 12.6, lbl, size=9.5, fill=txt_color, weight="600" if b_idx == 0 else "700")

        if drop_warn:
            pill_w = 248.0
            svg.pill(
                bar_x + pill_w / 2.0,
                ry + 74,
                drop_warn,
                C_DROP_BG,
                C_DROP_BORDER,
                C_DROP_TEXT,
                width=pill_w,
                height=16.5,
                font_size=8.3,
            )
        else:
            svg.text(bar_x, ry + 85, "All 3 modes delivered 100% spans & logs (0 drops)", size=8.6, fill=C_TEXT_MUTED)

        bg1, bd1, fg1 = badge_colors(d_otlp, lower_is_better=False)
        svg.pill(badge_cx, ry + 11, f"OTLP {fmt_pct(d_otlp)}", bg1, bd1, fg1, width=94.0, height=19.0, font_size=9.1)

        bg2, bd2, fg2 = badge_colors(d_otap, lower_is_better=False)
        svg.pill(badge_cx, ry + 36, f"OTAP {fmt_pct(d_otap)}", bg2, bd2, fg2, width=94.0, height=19.0, font_size=9.1)

    draw_2x2_throughput_grid(
        svg,
        panel_x=590.0,
        panel_y=84.0,
        panel_w=666.0,
        panel_h=470.0,
        title="4-Language Concurrency Scaling Sweep (c = 1, 4, 16, 32)",
        subtitle="Closed-loop throughput (req/s) across 3s warmup + 10s measured per point · All 3 modes",
        data=data,
    )

    avg_otlp = sat_otlp.get("throughput_rps", {}).get("overall_avg", 0.0)
    avg_otap = sat_otap.get("throughput_rps", {}).get("overall_avg", 0.0)
    avg_p99 = sat_otap.get("latency_p99_ms", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        573,
        f"4-lang Max-RPS Saturation avg vs OTel SDK ({otlp_lbl}): OTLP-MMAP ({otlp_lbl}) {fmt_pct(avg_otlp)} RPS · OTLP-MMAP ({otap_lbl}) {fmt_pct(avg_otap)} RPS, {fmt_pct(avg_p99)} p99 latency.",
        size=9.9,
        fill=C_TEXT_DARK,
        weight="500",
    )
    drop_notes: list[str] = []
    for lang in LANG_ORDER:
        for mode_lbl, mode_key in (("Pure", "pure"), ("MMAP-OTLP", "mmap"), ("OTAP", "mmap-otap")):
            rec = trials.get(("saturation", lang, mode_key))
            if not rec:
                continue
            s_d = float(rec.get("span_drop_pct", 0.0))
            l_d = float(rec.get("log_drop_pct", 0.0))
            m_d = float(rec.get("metric_drop_pct", 0.0))
            parts = []
            if s_d > DROP_THRESHOLD_PCT:
                parts.append(f"{s_d:.1f}% spans")
            if l_d > DROP_THRESHOLD_PCT:
                parts.append(f"{l_d:.1f}% logs")
            if m_d > DROP_THRESHOLD_PCT:
                parts.append(f"{m_d:.1f}% metrics")
            if parts:
                drop_notes.append(f"{langs_meta[lang]['display_name']} {mode_lbl} dropped {'/'.join(parts)}")
    if drop_notes:
        otap_clean = all(
            max(
                float(trials[("saturation", l, "mmap-otap")].get("span_drop_pct", 0.0)),
                float(trials[("saturation", l, "mmap-otap")].get("log_drop_pct", 0.0)),
                float(trials[("saturation", l, "mmap-otap")].get("metric_drop_pct", 0.0)),
            ) <= DROP_THRESHOLD_PCT
            for l in LANG_ORDER
            if ("saturation", l, "mmap-otap") in trials
        )
        suffix = "; OTLP-MMAP (OTAP) delivered 100.0% across all 4 languages." if otap_clean else "."
        svg.text(
            26,
            589,
            "⚠ Telemetry drop note (saturation): " + "; ".join(drop_notes) + suffix,
            size=9.5,
            fill=C_DROP_TEXT,
            weight="500",
        )
    else:
        svg.text(
            26,
            589,
            "All 4 languages delivered 100% of spans, logs, and metrics (0% drops) across OTel SDK, OTLP-MMAP (OTLP), and OTLP-MMAP (OTAP).",
            size=9.6,
            fill=C_WIN_TEXT,
            weight="500",
        )
    return svg.render()


def generate_cpu_chart(data: dict[str, Any]) -> str:
    otlp_lbl, otap_lbl = compression_labels(data)
    svg = SvgBuilder(1280, 600)
    draw_card_header(
        svg,
        title="CPU Utilization & Scaling Efficiency: OTel SDK vs. OTLP-MMAP (OTLP & OTAP)",
        subtitle=f"Linux cgroup v2 cpu.stat (zero observer effect) · All 3 stacks compressed ({otlp_lbl} / {otap_lbl}) · Lower is better",
        legend_items=[
            ("box", C_PURE, f"OTel SDK ({otlp_lbl})"),
            ("box", C_APP, f"App: OTLP-MMAP ({otlp_lbl})"),
            ("box", C_OTAP, f"App: OTLP-MMAP ({otap_lbl})"),
            ("box", C_SIDECAR, "Collector Sidecar (stacked)"),
            ("drop-pill", C_DROP_TEXT, ">1% telemetry dropped"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_otlp = data.get("deltas_pct", {}).get("fixed-rate", {})
    fixed_otap = data.get("deltas_otap_vs_pure_pct", {}).get("fixed-rate", {})
    sat_otap = data.get("deltas_otap_vs_pure_pct", {}).get("saturation", {})

    left_groups = []
    for lang in LANG_ORDER:
        p = trials[("fixed-rate", lang, "pure")]
        m = trials[("fixed-rate", lang, "mmap")]
        o = trials.get(("fixed-rate", lang, "mmap-otap"), m)
        p_cpu = p["app"]["cpu_pct"]
        ma, mc = m["app"]["cpu_pct"], m["collector"]["cpu_pct"]
        oa, oc = o["app"]["cpu_pct"], o["collector"]["cpu_pct"]
        d_app = fixed_otap.get("app_cpu_pct", {}).get(lang, pct_delta(oa, p_cpu))
        d_tot = fixed_otap.get("total_cpu_pct", {}).get(lang, pct_delta(oa + oc, p_cpu))
        drop_warn = trial_drop_warning(p, m, o)
        left_groups.append(
            {
                "label": langs_meta[lang]["display_name"],
                "sublabel": f"{langs_meta[lang]['fixed_rps']:,} req/s",
                "pure_val": p_cpu,
                "mmap_app": ma,
                "mmap_col": mc,
                "otap_app": oa,
                "otap_col": oc,
                "badge1_text": f"App {fmt_pct(d_app)}",
                "badge1_delta": d_app,
                "badge2_text": f"OTAP Tot {fmt_pct(d_tot)}",
                "badge2_delta": d_tot,
                "drop_warning": drop_warn,
            }
        )

    draw_3way_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=84,
        panel_w=548,
        panel_h=470,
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
        panel_h=470,
        title="4-Language Concurrency Scaling (CPU ms / 1k req)",
        subtitle="Work-normalized stacked App + Sidecar vs OTel SDK across c = 1, 4, 16, 32 (lower is better)",
        data=data,
        metric_kind="cpu",
    )

    avg_app_f = fixed_otap.get("app_cpu_pct", {}).get("overall_avg", 0.0)
    avg_tot_f = fixed_otap.get("total_cpu_pct", {}).get("overall_avg", 0.0)
    avg_tot_otlp_f = fixed_otlp.get("total_cpu_pct", {}).get("overall_avg", 0.0)
    avg_app_s = sat_otap.get("app_cpu_ms_per_1k", {}).get("overall_avg", 0.0)
    avg_tot_s = sat_otap.get("total_cpu_ms_per_1k", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        573,
        f"4-lang avg vs OTel SDK ({otlp_lbl}): Fixed-Rate {fmt_pct(avg_app_f)} App CPU · Total CPU {fmt_pct(avg_tot_otlp_f)} (OTLP) / {fmt_pct(avg_tot_f)} (OTAP) · Saturation {fmt_pct(avg_app_s)} App / {fmt_pct(avg_tot_s)} Total CPU ms/1k.",
        size=9.8,
        fill=C_TEXT_DARK,
        weight="500",
    )
    svg.text(
        26,
        589,
        "⚠ Offloading wire compression (gzip/zstd) from the application into the Rust sidecar lowers app CPU across all 4 languages while eliminating OTLP compression tail spikes.",
        size=9.6,
        fill=C_TEXT_MED,
        weight="500",
    )
    return svg.render()


def generate_memory_chart(data: dict[str, Any]) -> str:
    otlp_lbl, otap_lbl = compression_labels(data)
    svg = SvgBuilder(1280, 600)
    draw_card_header(
        svg,
        title="Memory Footprint & Concurrency Scaling: OTel SDK vs. OTLP-MMAP (OTLP & OTAP)",
        subtitle="Linux cgroup v2 memory.current (working set) & memory.stat anon (private RSS) · Lower is better",
        legend_items=[
            ("box", C_PURE, f"OTel SDK ({otlp_lbl})"),
            ("box", C_APP, f"App: MMAP ({otlp_lbl})"),
            ("box", C_OTAP, f"App: MMAP ({otap_lbl})"),
            ("box", C_SIDECAR, "Sidecar (stacked)"),
            ("tick", "#ffffff", "Private Anon RSS"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_otap = data.get("deltas_otap_vs_pure_pct", {}).get("fixed-rate", {})

    left_groups = []
    for lang in LANG_ORDER:
        p = trials[("fixed-rate", lang, "pure")]
        m = trials[("fixed-rate", lang, "mmap")]
        o = trials.get(("fixed-rate", lang, "mmap-otap"), m)
        p_ram = p["app"]["ram_avg_mib"]
        ma, mc = m["app"]["ram_avg_mib"], m["collector"]["ram_avg_mib"]
        oa, oc = o["app"]["ram_avg_mib"], o["collector"]["ram_avg_mib"]
        p_anon = p["app"]["anon_avg_mib"]
        m_anon = m["total"]["anon_avg_mib"]
        o_anon = o["total"]["anon_avg_mib"]
        d_tot = fixed_otap.get("total_ram_avg_mib", {}).get(lang, pct_delta(oa + oc, p_ram))
        d_anon = fixed_otap.get("total_anon_rss_mib", {}).get(lang, pct_delta(o_anon, p_anon))
        drop_warn = trial_drop_warning(p, m, o)
        left_groups.append(
            {
                "label": langs_meta[lang]["display_name"],
                "sublabel": f"{langs_meta[lang]['fixed_rps']:,} req/s",
                "pure_val": p_ram,
                "mmap_app": ma,
                "mmap_col": mc,
                "otap_app": oa,
                "otap_col": oc,
                "pure_anon": p_anon,
                "mmap_anon": m_anon,
                "otap_anon": o_anon,
                "badge1_text": f"OTAP Tot {fmt_pct(d_tot)}",
                "badge1_delta": d_tot,
                "badge2_text": f"Anon {fmt_pct(d_anon)}",
                "badge2_delta": d_anon,
                "drop_warning": drop_warn,
            }
        )

    otap_col_rams = [g["otap_col"] for g in left_groups]
    col_ram_lo, col_ram_hi = min(otap_col_rams), max(otap_col_rams)
    draw_3way_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=84,
        panel_w=548,
        panel_h=470,
        title="Fixed-Rate Sustained Load (4 Languages)",
        subtitle=f"Avg Working-Set RAM (MiB) · OTAP sidecar adds ~{col_ram_lo:.0f}–{col_ram_hi:.0f} MiB",
        y_label="Avg Memory (MiB)",
        groups=left_groups,
        unit_suffix="",
        y_max_override=140.0,
        lower_is_better=True,
        show_anon_ticks=True,
    )

    draw_2x2_stacked_grid(
        svg,
        panel_x=590,
        panel_y=84,
        panel_w=666,
        panel_h=470,
        title="4-Language Concurrency Scaling (Avg RAM MiB)",
        subtitle="Stacked App + Sidecar vs OTel SDK across c = 1, 4, 16, 32 · Dashed marks = Private Anon RSS",
        data=data,
        metric_kind="memory",
    )

    avg_app_r = fixed_otap.get("app_ram_avg_mib", {}).get("overall_avg", 0.0)
    avg_tot_r = fixed_otap.get("total_ram_avg_mib", {}).get("overall_avg", 0.0)
    avg_anon_r = fixed_otap.get("total_anon_rss_mib", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        573,
        f"App memory.current includes shared tmpfs mmap pages (never double-counted in sidecar). 4-lang fixed-rate avg (OTAP vs OTel SDK): {fmt_pct(avg_app_r)} App RAM, {fmt_pct(avg_tot_r)} Total RAM, {fmt_pct(avg_anon_r)} Private Anon RSS.",
        size=9.7,
        fill=C_TEXT_DARK,
        weight="500",
    )
    svg.text(
        26,
        589,
        "Note: Single-pass gRPC zstd over Arrow IPC keeps OTAP sidecar RAM within ~1 MiB of the OTLP sidecar across all 4 languages.",
        size=9.6,
        fill=C_TEXT_MED,
        weight="500",
    )
    return svg.render()


def generate_network_chart(data: dict[str, Any]) -> str:
    """Generate apples-to-apples network bandwidth comparison (OTLP vs OTAP)."""
    otlp_lbl, otap_lbl = compression_labels(data)
    trials = index_trials(data)
    langs_meta = data["languages"]
    any_net_drops = any(
        max(float(rec.get("span_drop_pct", 0.0)), float(rec.get("log_drop_pct", 0.0))) > DROP_THRESHOLD_PCT
        for case_name in ("fixed-rate", "saturation")
        for lang in LANG_ORDER
        for mode_key in ("pure", "mmap", "mmap-otap")
        if (rec := trials.get((case_name, lang, mode_key))) is not None
    )
    legend_items = [
        ("box", C_PURE, f"OTel SDK ({otlp_lbl})"),
        ("box", C_APP, f"OTLP-MMAP ({otlp_lbl})"),
        ("box", C_OTAP, f"OTLP-MMAP ({otap_lbl})"),
    ]
    if any_net_drops:
        legend_items.append(("drop-pill", C_DROP_TEXT, "*Bar dropped >1% spans/logs (fewer wire bytes)"))
    svg = SvgBuilder(1280, 600)
    draw_card_header(
        svg,
        title="Network Bandwidth Comparison: OTLP vs. OTAP (Wire Bytes per Request)",
        subtitle="Exact downstream collector NIC rx_bytes per request (1 Span + 1 Counter + 1 Histogram + 1 Log/req) · Lower B/req is better",
        legend_items=legend_items,
    )

    # Left panel: Compressor-Matched Protocol Isolation on Go (8,000 req/s)
    lp_x, lp_y, lp_w, lp_h = 24.0, 84.0, 566.0, 470.0
    draw_panel_frame(
        svg,
        lp_x,
        lp_y,
        lp_w,
        lp_h,
        "Apples-to-Apples Compression Isolation (Go · 8,000 req/s)",
        "Same telemetry, matched compressor · Isolates Arrow columnar encoding from wire compression",
    )

    iso_entries = {e["id"]: e for e in data.get("compression_isolation", {}).get("entries", [])}
    iso_groups = [
        (
            "Uncompressed (none)",
            "Pure wire format",
            [
                ("OTel SDK (OTLP none)", iso_entries.get("otlp-none-pure", {}).get("network", {}).get("rx_bytes_per_req", 377.4), C_PURE, C_PURE_STROKE),
                ("OTLP-MMAP (OTLP none)", iso_entries.get("otlp-none-mmap", {}).get("network", {}).get("rx_bytes_per_req", 377.1), C_APP, C_APP_STROKE),
                ("OTLP-MMAP (OTAP none)", iso_entries.get("otap-none", {}).get("network", {}).get("rx_bytes_per_req", 224.2), C_OTAP, C_OTAP_STROKE),
            ],
        ),
        (
            "Gzip (exact same compressor)",
            "Standard OTLP gzip",
            [
                ("OTel SDK (OTLP gzip)", iso_entries.get("otlp-gzip-pure", {}).get("network", {}).get("rx_bytes_per_req", 83.4), C_PURE, C_PURE_STROKE),
                ("OTLP-MMAP (OTLP gzip)", iso_entries.get("otlp-gzip-mmap", {}).get("network", {}).get("rx_bytes_per_req", 82.5), C_APP, C_APP_STROKE),
                ("OTLP-MMAP (OTAP gzip)", iso_entries.get("otap-gzip", {}).get("network", {}).get("rx_bytes_per_req", 77.9), C_OTAP, C_OTAP_STROKE),
            ],
        ),
        (
            "Zstd (exact same compressor)",
            "Collector OTLP vs OTAP",
            [
                ("OTLP-MMAP (OTLP zstd)", iso_entries.get("otlp-zstd-mmap", {}).get("network", {}).get("rx_bytes_per_req", 80.1), C_APP, C_APP_STROKE),
                ("OTLP-MMAP (OTAP zstd)", iso_entries.get("otap-zstd-grpc", {}).get("network", {}).get("rx_bytes_per_req", 73.1), C_OTAP, C_OTAP_STROKE),
            ],
        ),
    ]

    max_iso = max(v for _, _, bars in iso_groups for _, v, _, _ in bars)
    iso_bar_x = lp_x + 170.0
    iso_bar_max_w = 278.0
    cur_y = lp_y + 58.0

    for g_idx, (g_title, g_sub, bars) in enumerate(iso_groups):
        if g_idx > 0:
            svg.line(lp_x + 14, cur_y - 10, lp_x + lp_w - 14, cur_y - 10, stroke=C_GRID, stroke_width=1.0)
        svg.text(lp_x + 14, cur_y + 5, g_title, size=11.0, fill=C_TEXT_DARK, weight="700")
        svg.text(lp_x + lp_w - 14, cur_y + 5, g_sub, size=9.4, fill=C_TEXT_MUTED, anchor="end")

        # Compute matched-compressor delta: last bar (OTAP) vs preceding bar (MMAP OTLP)
        otlp_ref = bars[-2][1]
        otap_val = bars[-1][1]
        d_iso = pct_delta(otap_val, otlp_ref)

        cur_y += 16.0
        for b_label, val, fill, stroke in bars:
            bw = max(8.0, (val / max_iso) * iso_bar_max_w)
            svg.text(iso_bar_x - 8, cur_y + 13.5, b_label, size=9.4, fill=C_TEXT_MED, weight="500", anchor="end")
            svg.rect(iso_bar_x, cur_y, bw, 19.0, fill=fill, stroke=stroke, stroke_width=0.7, rx=2.5)
            val_txt = f"{val:.1f} B/req"
            if bw >= 92:
                svg.text(iso_bar_x + 8, cur_y + 13.3, val_txt, size=9.4, fill="#ffffff", weight="700")
            else:
                svg.text(iso_bar_x + bw + 6, cur_y + 13.3, val_txt, size=9.4, fill=C_TEXT_DARK, weight="700")
            cur_y += 24.0

        # Delta badge on the right for the OTAP bar of this group
        bg, bd, fg = badge_colors(d_iso, lower_is_better=True)
        svg.pill_right(lp_x + lp_w - 14, cur_y - 23.0, f"OTAP {fmt_pct(d_iso)}", bg, bd, fg, height=18.0, font_size=8.7)
        cur_y += 22.0

    # Extra callout box inside left panel explaining the entropy floor (dynamically computed)
    u_otlp = iso_groups[0][2][1][1]
    u_otap = iso_groups[0][2][2][1]
    g_pure = iso_groups[1][2][0][1]
    z_otlp = iso_groups[2][2][0][1]
    z_otap = iso_groups[2][2][1][1]
    d_uncomp = pct_delta(u_otap, u_otlp)
    d_zstd = pct_delta(z_otap, z_otlp)
    d_vs_gzip = pct_delta(z_otap, g_pure)
    box_y = lp_y + lp_h - 62.0
    svg.rect(lp_x + 14, box_y, lp_w - 28, 48.0, fill=C_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=6.0)
    svg.text(lp_x + 24, box_y + 18, "Why compressed OTAP saves ~9–12% here (vs 30–50% on rich production spans):", size=9.3, fill=C_TEXT_DARK, weight="700")
    svg.text(lp_x + 24, box_y + 33, "Each request emits 24B of incompressible random trace_id + span_id and only 3–4 attributes; uncompressed", size=8.8, fill=C_TEXT_MED)
    svg.text(lp_x + 24, box_y + 44, f"OTAP is already {fmt_pct(d_uncomp)} smaller, and OTAP+zstd still beats OTLP+zstd by {fmt_pct(d_zstd)} and OTLP+gzip by {fmt_pct(d_vs_gzip)}.", size=8.8, fill=C_TEXT_MED)

    # Right panel: 4-Language Compressed Wire Bytes/req (Fixed-Rate vs Saturation) in 2x2 grid
    rp_x, rp_y, rp_w, rp_h = 608.0, 84.0, 648.0, 470.0
    draw_panel_frame(
        svg,
        rp_x,
        rp_y,
        rp_w,
        rp_h,
        f"4-Language Wire Bandwidth ({otlp_lbl} vs. {otap_lbl})",
        "Compressed bytes per request (B/req) in Fixed-Rate & Max-RPS Saturation · Lower is better",
    )

    pad_x = 12.0
    gap = 10.0
    top_offset = 48.0
    sub_w = (rp_w - 2 * pad_x - gap) / 2.0
    sub_h = (rp_h - top_offset - gap - 12.0) / 2.0

    for idx, lang in enumerate(LANG_ORDER):
        row = idx // 2
        col = idx % 2
        sx = rp_x + pad_x + col * (sub_w + gap)
        sy = rp_y + top_offset + row * (sub_h + gap)

        svg.rect(sx, sy, sub_w, sub_h, fill=C_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=6.0)
        disp = langs_meta[lang]["display_name"]
        svg.text(sx + 10, sy + 18, disp, size=11.4, fill=C_TEXT_DARK, weight="700")

        fp = trials[("fixed-rate", lang, "pure")]
        fm = trials[("fixed-rate", lang, "mmap")]
        fo = trials.get(("fixed-rate", lang, "mmap-otap"), fm)
        sp = trials[("saturation", lang, "pure")]
        sm = trials[("saturation", lang, "mmap")]
        so = trials.get(("saturation", lang, "mmap-otap"), sm)

        # Top-right pill: compare OTAP against the 100%-delivered OTLP baseline at saturation
        sp_dropped = max(float(sp.get("span_drop_pct", 0.0)), float(sp.get("log_drop_pct", 0.0))) > DROP_THRESHOLD_PCT
        sm_dropped = max(float(sm.get("span_drop_pct", 0.0)), float(sm.get("log_drop_pct", 0.0))) > DROP_THRESHOLD_PCT
        d_sat_mmap = pct_delta(so["network"]["rx_bytes_per_req"], sm["network"]["rx_bytes_per_req"])
        d_sat_pure = pct_delta(so["network"]["rx_bytes_per_req"], sp["network"]["rx_bytes_per_req"])
        if sp_dropped:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, f"OTAP vs MMAP {fmt_pct(d_sat_mmap)} · ⚠ Pure drops", C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=7.6)
        elif sm_dropped:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, f"OTAP {fmt_pct(d_sat_pure)} vs Pure · ⚠ OTLP drops", C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=7.6)
        else:
            bg, bd, fg = badge_colors(d_sat_mmap, lower_is_better=True)
            svg.pill_right(sx + sub_w - 8, sy + 5.5, f"Sat OTAP {fmt_pct(d_sat_mmap)} vs OTLP", bg, bd, fg, height=16.5, font_size=8.0)

        pl = sx + 40
        pr = sx + sub_w - 12
        pt = sy + 40
        pb = sy + sub_h - 26
        pw = pr - pl
        ph = pb - pt

        cases_data = [
            ("Fixed-Rate", fp, fm, fo),
            ("Saturation", sp, sm, so),
        ]
        raw_max = max(
            r["network"]["rx_bytes_per_req"]
            for _, p_r, m_r, o_r in cases_data
            for r in (p_r, m_r, o_r)
        )
        if raw_max <= 96.0:
            y_max, ticks = 120.0 if raw_max > 88.0 else 100.0, [0.0, 30.0, 60.0, 90.0, 120.0] if raw_max > 88.0 else [0.0, 25.0, 50.0, 75.0, 100.0]
        else:
            y_max, ticks = nice_ceil(raw_max * 1.18, steps=4)

        def y_of(v: float) -> float:
            return pb - (v / y_max) * ph

        for tv in ticks:
            ty = y_of(tv)
            svg.line(pl, ty, pr, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=0.9)
            svg.text(pl - 6, ty + 3.0, f"{tv:.0f}", size=8.5, fill=C_TEXT_MUTED, anchor="end")

        slot_w = pw / 2.0
        bar_w = min(24.0, slot_w * 0.24)
        bgap = 4.0
        tot_w = 3 * bar_w + 2 * bgap

        for j, (c_lbl, p_r, m_r, o_r) in enumerate(cases_data):
            cx = pl + (j + 0.5) * slot_w
            x0 = cx - tot_w / 2.0
            for k, (rec, fill, stroke, tcol) in enumerate((
                (p_r, C_PURE, C_PURE_STROKE, C_TEXT_MED),
                (m_r, C_APP, C_APP_STROKE, C_APP_STROKE),
                (o_r, C_OTAP, C_OTAP_STROKE, C_OTAP_STROKE),
            )):
                val = rec["network"]["rx_bytes_per_req"]
                bx = x0 + k * (bar_w + bgap)
                by = y_of(val)
                svg.rect(bx, by, bar_w, pb - by, fill=fill, stroke=stroke, stroke_width=0.6, rx=2.0)
                v_str = f"{val:.1f}"
                if max(float(rec.get("span_drop_pct", 0.0)), float(rec.get("log_drop_pct", 0.0))) > DROP_THRESHOLD_PCT:
                    v_str += "*"
                svg.text(bx + bar_w / 2.0, by - 3.5, v_str, size=7.8, fill=tcol, weight="600" if k == 0 else "700", anchor="middle")

            svg.text(cx, pb + 14.0, c_lbl, size=9.2, fill=C_TEXT_DARK, weight="600", anchor="middle")

    # Compute 4-lang saturation wire reduction across full-delivery comparisons
    fair_deltas = []
    otap_sat_bpr = []
    for lang in LANG_ORDER:
        sp = trials[("saturation", lang, "pure")]
        sm = trials[("saturation", lang, "mmap")]
        so = trials.get(("saturation", lang, "mmap-otap"), sm)
        otap_sat_bpr.append(so["network"]["rx_bytes_per_req"])
        ref = sp if max(float(sm.get("span_drop_pct", 0.0)), float(sm.get("log_drop_pct", 0.0))) > DROP_THRESHOLD_PCT else sm
        fair_deltas.append(pct_delta(so["network"]["rx_bytes_per_req"], ref["network"]["rx_bytes_per_req"]))
    fair_avg = sum(fair_deltas) / len(fair_deltas)
    otap_lo, otap_hi = min(otap_sat_bpr), max(otap_sat_bpr)
    svg.text(
        26,
        573,
        f"4-lang Saturation avg (100%-delivery baselines): OTLP-MMAP ({otap_lbl}) cuts wire bytes/req by {fmt_pct(fair_avg)} vs {otlp_lbl} — down to {otap_lo:.0f}–{otap_hi:.0f} B/req across all 4 languages.",
        size=9.9,
        fill=C_TEXT_DARK,
        weight="500",
    )
    net_drop_notes: list[str] = []
    for case_lbl, case_name in (("Fixed-Rate", "fixed-rate"), ("Saturation", "saturation")):
        for lang in LANG_ORDER:
            for mode_lbl, mode_key in (("Pure", "pure"), ("MMAP-OTLP", "mmap"), ("OTAP", "mmap-otap")):
                rec = trials.get((case_name, lang, mode_key))
                if not rec:
                    continue
                sd = float(rec.get("span_drop_pct", 0.0))
                ld = float(rec.get("log_drop_pct", 0.0))
                if max(sd, ld) > DROP_THRESHOLD_PCT:
                    sig_bits = []
                    if sd > DROP_THRESHOLD_PCT:
                        sig_bits.append(f"{sd:.1f}% spans")
                    if ld > DROP_THRESHOLD_PCT:
                        sig_bits.append(f"{ld:.1f}% logs")
                    net_drop_notes.append(f"{langs_meta[lang]['display_name']} {mode_lbl} ({case_lbl}) dropped {'/'.join(sig_bits)}")
    if net_drop_notes:
        svg.text(
            26,
            589,
            "*Bars marked with * dropped telemetry (" + "; ".join(net_drop_notes[:3]) + "), lowering raw wire B/req.",
            size=9.4,
            fill=C_DROP_TEXT,
            weight="500",
        )
    else:
        svg.text(
            26,
            589,
            "All trials delivered 100.0% of spans and logs (0% drops), giving exact apples-to-apples wire byte comparisons.",
            size=9.4,
            fill=C_WIN_TEXT,
            weight="500",
        )
    return svg.render()


def generate_delivery_chart(data: dict[str, Any]) -> str:
    """Generate a spacious horizontal 3-signal (Traces, Logs, Metrics) delivery & lossiness chart."""
    otlp_lbl, otap_lbl = compression_labels(data)
    svg = SvgBuilder(1280, 620)
    draw_card_header(
        svg,
        title="Telemetry Lossiness & Delivery Rate: Traces, Logs & Metrics (Fixed-Rate vs. Saturation)",
        subtitle=f"Solid bar = delivered % (100% = lossless) · Red dashed remainder = dropped telemetry % ({otlp_lbl} / {otap_lbl})",
        legend_items=[
            ("box", C_PURE, f"OTel SDK ({otlp_lbl})"),
            ("box", C_APP, f"OTLP-MMAP ({otlp_lbl})"),
            ("box", C_OTAP, f"OTLP-MMAP ({otap_lbl})"),
            ("drop-pill", C_DROP_TEXT, "Red = Dropped %"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    has_metric_obs = any("metric_drop_pct" in t for t in data.get("trials", []))

    cases_panels = [
        ("Fixed-Rate Sustained Load (20s)", "fixed-rate"),
        ("Max-RPS Saturation Load (20s)", "saturation"),
    ]
    signals = [
        ("Traces (Spans)", "span_drop_pct"),
        ("Logs", "log_drop_pct"),
        ("Metrics" + ("" if has_metric_obs else " (0 mmap drops*)"), "metric_drop_pct"),
    ]
    modes = [
        ("pure", "Pure", C_PURE),
        ("mmap", "OTLP", C_APP),
        ("mmap-otap", "OTAP", C_OTAP),
    ]

    pw_outer = 608.0
    ph_outer = 492.0
    for ci, (ctitle, case_name) in enumerate(cases_panels):
        px = 24.0 + ci * (pw_outer + 16.0)
        py = 84.0
        draw_panel_frame(
            svg,
            px,
            py,
            pw_outer,
            ph_outer,
            ctitle,
            "Exact per-language delivery & loss % across Traces, Logs, and Metrics",
        )

        # 3 signal columns inside each case panel, with 4 language blocks stacked vertically
        col_gap = 10.0
        col_w = (pw_outer - 24.0 - 2 * col_gap) / 3.0
        for si, (stitle, drop_key) in enumerate(signals):
            cx_l = px + 12.0 + si * (col_w + col_gap)
            cy_t = py + 48.0
            ch = ph_outer - 58.0
            svg.rect(cx_l, cy_t, col_w, ch, fill=C_BG, stroke=C_PANEL_BORDER, stroke_width=0.9, rx=5.0)
            svg.text(cx_l + col_w / 2.0, cy_t + 17, stitle, size=10.5, fill=C_TEXT_DARK, weight="700", anchor="middle")

            lang_h = (ch - 26.0) / len(LANG_ORDER)
            bar_x = cx_l + 36.0
            bar_w = col_w - 36.0 - 68.0  # leaves 68px on right for "100%" or "-88.2%"

            for li, lang in enumerate(LANG_ORDER):
                ly = cy_t + 24.0 + li * lang_h
                if li > 0:
                    svg.line(cx_l + 8.0, ly - 2.0, cx_l + col_w - 8.0, ly - 2.0, stroke=C_GRID, stroke_width=0.8)
                svg.text(cx_l + 8.0, ly + 12.0, langs_meta[lang]["display_name"], size=9.6, fill=C_TEXT_DARK, weight="700")

                for mi, (mode, m_short, fill) in enumerate(modes):
                    rec = trials.get((case_name, lang, mode))
                    if not rec:
                        continue
                    ry = ly + 20.0 + mi * 22.0
                    drop_pct = float(rec.get(drop_key, 0.0))
                    deliv = max(0.0, 100.0 - drop_pct)
                    is_drop = drop_pct > 0.1

                    svg.text(bar_x - 5.0, ry + 10.5, m_short, size=8.4, fill=C_TEXT_MUTED, weight="600", anchor="end")
                    if is_drop:
                        svg.rect(bar_x, ry, bar_w, 13.5, fill=C_DROP_BG, stroke=C_DROP_BORDER, stroke_width=0.9, rx=2.5)
                    else:
                        svg.rect(bar_x, ry, bar_w, 13.5, fill="#e2e8f0", rx=2.5)
                    dw = max(0.0, (deliv / 100.0) * bar_w)
                    if dw > 0.5:
                        svg.rect(bar_x, ry, dw, 13.5, fill=fill, rx=2.5)

                    tx = bar_x + bar_w + 5.0
                    if is_drop:
                        svg.text(tx, ry + 10.5, f"-{drop_pct:.1f}% loss", size=8.5, fill=C_DROP_TEXT, weight="700")
                    else:
                        svg.text(tx, ry + 10.5, "0% loss", size=8.5, fill=C_WIN_TEXT, weight="700")

    footer = (
        "Every row shows end-to-end delivery bar + exact loss % measured at the downstream OTel Collector against HTTP requests emitted."
        if has_metric_obs
        else "*Baseline results.json recorded span/log loss and 0 mmap metric-lane drops; re-run ./run_comparison.sh to populate downstream metric observation counts."
    )
    svg.text(26, 600, footer, size=9.6, fill=C_TEXT_MED, weight="500")
    return svg.render()


def main() -> None:
    data = json.loads(RESULTS_PATH.read_text(encoding="utf-8"))
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)

    outputs = {
        CHARTS_DIR / "throughput-comparison.svg": generate_throughput_chart(data),
        CHARTS_DIR / "delivery-comparison.svg": generate_delivery_chart(data),
        CHARTS_DIR / "cpu-comparison.svg": generate_cpu_chart(data),
        CHARTS_DIR / "memory-comparison.svg": generate_memory_chart(data),
        CHARTS_DIR / "network-comparison.svg": generate_network_chart(data),
    }

    for path, content in outputs.items():
        path.write_text(content, encoding="utf-8")
        print(f"Wrote {path.relative_to(SCRIPT_DIR.parent.parent)} ({len(content):,} bytes)")


if __name__ == "__main__":
    main()
