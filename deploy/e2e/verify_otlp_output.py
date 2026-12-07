#!/usr/bin/env python3
"""Reusable OTLP/JSON output verifier for OTLP-MMAP v2 Docker & Kubernetes E2E tests.

Parses JSON lines written by the OpenTelemetry Collector `file` exporter
(`/otel-output/otlp-output.json`) and asserts per-service telemetry integrity
according to the Polyglot Demo Container Contract:

  - Traces: exact/minimum span count, valid non-zero traceId & spanId, valid
    timestamps, span names (`span-<i>`), attributes (`demo.lang`, `demo.seq`),
    span event `work.done`, and status `OK`.
  - Metrics: monotonic Counter `demo.requests` sum and Histogram `demo.latency_ms`
    observation count (handling both Cumulative and Delta temporalities), plus
    attributes `demo.lang` and `http.method="GET"`.
  - Logs: exact/minimum log count, `eventName == "demo.log"`, severity `INFO`,
    non-empty body `"hello from <lang> <i>"`, and `demo.lang` attribute.
"""

from __future__ import annotations

import argparse
import base64
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

KNOWN_LANGS = {"rust", "java", "go", "python", "nodejs"}
HEX_32_RE = re.compile(r"^[0-9a-fA-F]{32}$")
HEX_16_RE = re.compile(r"^[0-9a-fA-F]{16}$")
SPAN_NAME_RE = re.compile(r"^span-(\d+)$")


def decode_any_value(val: dict[str, Any] | None) -> Any:
    """Decode an OTLP JSON AnyValue object into a Python scalar/container."""
    if not isinstance(val, dict):
        return None
    if "stringValue" in val:
        return val["stringValue"]
    if "intValue" in val:
        return int(val["intValue"])
    if "doubleValue" in val:
        return float(val["doubleValue"])
    if "boolValue" in val:
        return bool(val["boolValue"])
    if "bytesValue" in val:
        return val["bytesValue"]
    if "arrayValue" in val:
        vals = val["arrayValue"].get("values", [])
        return [decode_any_value(v) for v in vals]
    if "kvlistValue" in val:
        kvs = val["kvlistValue"].get("values", [])
        return {kv.get("key", ""): decode_any_value(kv.get("value")) for kv in kvs}
    return None


def decode_attrs(attrs: list[dict[str, Any]] | None) -> dict[str, Any]:
    """Decode a list of OTLP JSON KeyValue objects into a dict."""
    out: dict[str, Any] = {}
    if not attrs:
        return out
    for item in attrs:
        key = item.get("key")
        if key is not None:
            out[key] = decode_any_value(item.get("value"))
    return out


def is_valid_id(raw: Any, expected_bytes: int) -> bool:
    """Validate an OTLP JSON traceId (16B) or spanId (8B) in hex or base64 form."""
    if not isinstance(raw, str) or not raw:
        return False
    expected_hex_len = expected_bytes * 2
    if expected_bytes == 16 and HEX_32_RE.match(raw):
        return any(ch != "0" for ch in raw)
    if expected_bytes == 8 and HEX_16_RE.match(raw):
        return any(ch != "0" for ch in raw)
    # Fallback: protojson sometimes encodes bytes fields as base64.
    if len(raw) != expected_hex_len:
        try:
            decoded = base64.b64decode(raw, validate=True)
            return len(decoded) == expected_bytes and any(b != 0 for b in decoded)
        except Exception:
            return False
    return False


def is_status_ok(status: dict[str, Any] | None) -> bool:
    if not isinstance(status, dict):
        return False
    code = status.get("code")
    return code in (1, "1", "STATUS_CODE_OK")


def is_severity_info(record: dict[str, Any]) -> bool:
    sev_num = record.get("severityNumber")
    sev_text = str(record.get("severityText", "")).upper()
    if sev_num in (9, "9", "SEVERITY_NUMBER_INFO"):
        return True
    if sev_text == "INFO":
        return True
    return False


def is_delta_temporality(temporality: Any) -> bool:
    return temporality in (1, "1", "AGGREGATION_TEMPORALITY_DELTA")


def to_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    return int(val)


def to_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    return float(val)


def attr_key(attrs: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((str(k), repr(v)) for k, v in attrs.items()))


@dataclass
class MetricSeriesAccumulator:
    """Tracks data points for a metric across Cumulative or Delta exports."""

    is_delta: bool = False
    is_monotonic: bool = False
    delta_total: float = 0.0
    # Cumulative series keyed by (sorted_attrs, start_time_unix_nano) -> max value
    cumulative_max: dict[tuple[tuple[tuple[str, str], ...], str], float] = field(
        default_factory=dict
    )
    histogram_delta_sum: float = 0.0
    histogram_cumulative_sum: dict[
        tuple[tuple[tuple[str, str], ...], str], float
    ] = field(default_factory=dict)
    seen_attrs: list[dict[str, Any]] = field(default_factory=list)
    data_points: int = 0

    def record(
        self,
        *,
        value: float,
        attrs: dict[str, Any],
        start_time: str,
        delta: bool,
        monotonic: bool = False,
        hist_sum: float | None = None,
    ) -> None:
        self.data_points += 1
        self.is_delta = delta
        if monotonic:
            self.is_monotonic = True
        self.seen_attrs.append(attrs)
        if delta:
            self.delta_total += value
            if hist_sum is not None:
                self.histogram_delta_sum += hist_sum
        else:
            key = (attr_key(attrs), start_time)
            prev = self.cumulative_max.get(key)
            if prev is None or value > prev:
                self.cumulative_max[key] = value
            if hist_sum is not None:
                prev_sum = self.histogram_cumulative_sum.get(key)
                if prev_sum is None or hist_sum > prev_sum:
                    self.histogram_cumulative_sum[key] = hist_sum

    def total(self) -> float:
        if self.is_delta:
            return self.delta_total
        return sum(self.cumulative_max.values())

    def total_hist_sum(self) -> float:
        if self.is_delta:
            return self.histogram_delta_sum
        return sum(self.histogram_cumulative_sum.values())


@dataclass
class ServiceTelemetry:
    spans: list[dict[str, Any]] = field(default_factory=list)
    logs: list[dict[str, Any]] = field(default_factory=list)
    counters: dict[str, MetricSeriesAccumulator] = field(
        default_factory=lambda: defaultdict(MetricSeriesAccumulator)
    )
    histograms: dict[str, MetricSeriesAccumulator] = field(
        default_factory=lambda: defaultdict(MetricSeriesAccumulator)
    )


def parse_otlp_file(path: Path) -> tuple[dict[str, ServiceTelemetry], int, int]:
    """Parse OTLP JSON lines file and return (services_map, total_lines, parse_errors)."""
    services: dict[str, ServiceTelemetry] = defaultdict(ServiceTelemetry)
    total_lines = 0
    parse_errors = 0

    with path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line:
                continue
            total_lines += 1
            try:
                doc = json.loads(line)
            except json.JSONDecodeError as exc:
                parse_errors += 1
                print(
                    f"WARNING: line {line_no} is not valid JSON: {exc}",
                    file=sys.stderr,
                )
                continue

            # 1. Traces
            for rs in doc.get("resourceSpans", []):
                res_attrs = decode_attrs(rs.get("resource", {}).get("attributes"))
                svc = str(res_attrs.get("service.name", "<unknown>"))
                bucket = services[svc]
                for ss in rs.get("scopeSpans", []):
                    for span in ss.get("spans", []):
                        bucket.spans.append(span)

            # 2. Metrics
            for rm in doc.get("resourceMetrics", []):
                res_attrs = decode_attrs(rm.get("resource", {}).get("attributes"))
                svc = str(res_attrs.get("service.name", "<unknown>"))
                bucket = services[svc]
                for sm in rm.get("scopeMetrics", []):
                    for metric in sm.get("metrics", []):
                        name = str(metric.get("name", ""))
                        if "sum" in metric:
                            sum_obj = metric["sum"]
                            delta = is_delta_temporality(
                                sum_obj.get("aggregationTemporality")
                            )
                            monotonic = bool(sum_obj.get("isMonotonic", False))
                            acc = bucket.counters[name]
                            for dp in sum_obj.get("dataPoints", []):
                                dp_attrs = decode_attrs(dp.get("attributes"))
                                start_t = str(dp.get("startTimeUnixNano", "0"))
                                if "asInt" in dp:
                                    val = float(to_int(dp["asInt"]))
                                else:
                                    val = to_float(dp.get("asDouble"))
                                acc.record(
                                    value=val,
                                    attrs=dp_attrs,
                                    start_time=start_t,
                                    delta=delta,
                                    monotonic=monotonic,
                                )
                        elif "histogram" in metric:
                            hist_obj = metric["histogram"]
                            delta = is_delta_temporality(
                                hist_obj.get("aggregationTemporality")
                            )
                            acc = bucket.histograms[name]
                            for dp in hist_obj.get("dataPoints", []):
                                dp_attrs = decode_attrs(dp.get("attributes"))
                                start_t = str(dp.get("startTimeUnixNano", "0"))
                                cnt = float(to_int(dp.get("count")))
                                h_sum = to_float(dp.get("sum"))
                                acc.record(
                                    value=cnt,
                                    attrs=dp_attrs,
                                    start_time=start_t,
                                    delta=delta,
                                    hist_sum=h_sum,
                                )
                        elif "exponentialHistogram" in metric:
                            hist_obj = metric["exponentialHistogram"]
                            delta = is_delta_temporality(
                                hist_obj.get("aggregationTemporality")
                            )
                            acc = bucket.histograms[name]
                            for dp in hist_obj.get("dataPoints", []):
                                dp_attrs = decode_attrs(dp.get("attributes"))
                                start_t = str(dp.get("startTimeUnixNano", "0"))
                                cnt = float(to_int(dp.get("count")))
                                h_sum = to_float(dp.get("sum"))
                                acc.record(
                                    value=cnt,
                                    attrs=dp_attrs,
                                    start_time=start_t,
                                    delta=delta,
                                    hist_sum=h_sum,
                                )

            # 3. Logs
            for rl in doc.get("resourceLogs", []):
                res_attrs = decode_attrs(rl.get("resource", {}).get("attributes"))
                svc = str(res_attrs.get("service.name", "<unknown>"))
                bucket = services[svc]
                for sl in rl.get("scopeLogs", []):
                    for rec in sl.get("logRecords", []):
                        bucket.logs.append(rec)

    return services, total_lines, parse_errors


def infer_lang(service_name: str, explicit_lang: str | None) -> str | None:
    if explicit_lang:
        return explicit_lang
    if service_name.startswith("demo-"):
        candidate = service_name[len("demo-") :]
        if candidate in KNOWN_LANGS:
            return candidate
    return None


def verify_service(
    svc_name: str,
    telemetry: ServiceTelemetry | None,
    *,
    expected_lang: str | None,
    expected_spans: int | None,
    min_spans: int | None,
    expected_metrics: int | None,
    min_metrics: int | None,
    expected_logs: int | None,
    min_logs: int | None,
    skip_spans: bool,
    skip_metrics: bool,
    skip_logs: bool,
) -> tuple[list[str], dict[str, Any]]:
    errors: list[str] = []
    summary: dict[str, Any] = {
        "service": svc_name,
        "lang": expected_lang,
        "spans": 0,
        "demo.requests": 0,
        "demo.latency_ms.count": 0,
        "logs": 0,
        "ok": False,
    }

    if telemetry is None:
        errors.append(f"[{svc_name}] no telemetry received at all")
        return errors, summary

    # --- Verify Spans ---
    spans = telemetry.spans
    summary["spans"] = len(spans)
    if not skip_spans:
        if expected_spans is not None and len(spans) != expected_spans:
            errors.append(
                f"[{svc_name}] span count mismatch: expected {expected_spans}, got {len(spans)}"
            )
        if min_spans is not None and len(spans) < min_spans:
            errors.append(
                f"[{svc_name}] span count below minimum: expected >= {min_spans}, got {len(spans)}"
            )

        seen_seqs: set[int] = set()
        bad_trace_ids = 0
        bad_span_ids = 0
        bad_timestamps = 0
        missing_work_done = 0
        bad_status = 0
        bad_lang_attr = 0
        bad_seq_attr = 0

        for span in spans:
            if not is_valid_id(span.get("traceId"), 16):
                bad_trace_ids += 1
            if not is_valid_id(span.get("spanId"), 8):
                bad_span_ids += 1

            start_ns = to_int(span.get("startTimeUnixNano"))
            end_ns = to_int(span.get("endTimeUnixNano"))
            if start_ns <= 0 or end_ns < start_ns:
                bad_timestamps += 1

            events = span.get("events", [])
            if not any(ev.get("name") == "work.done" for ev in events):
                missing_work_done += 1

            if not is_status_ok(span.get("status")):
                bad_status += 1

            attrs = decode_attrs(span.get("attributes"))
            if expected_lang is not None and attrs.get("demo.lang") != expected_lang:
                bad_lang_attr += 1
            elif expected_lang is None and "demo.lang" not in attrs:
                bad_lang_attr += 1

            name = str(span.get("name", ""))
            match = SPAN_NAME_RE.match(name)
            seq_attr = attrs.get("demo.seq")
            if match is None or not isinstance(seq_attr, int) or int(match.group(1)) != seq_attr:
                bad_seq_attr += 1
            else:
                seen_seqs.add(seq_attr)

        if bad_trace_ids:
            errors.append(f"[{svc_name}] {bad_trace_ids} spans had invalid/zero traceId")
        if bad_span_ids:
            errors.append(f"[{svc_name}] {bad_span_ids} spans had invalid/zero spanId")
        if bad_timestamps:
            errors.append(f"[{svc_name}] {bad_timestamps} spans had invalid timestamps")
        if missing_work_done:
            errors.append(
                f"[{svc_name}] {missing_work_done} spans missing required 'work.done' event"
            )
        if bad_status:
            errors.append(f"[{svc_name}] {bad_status} spans did not have status OK")
        if bad_lang_attr:
            errors.append(
                f"[{svc_name}] {bad_lang_attr} spans had missing or wrong 'demo.lang' attribute"
            )
        if bad_seq_attr:
            errors.append(
                f"[{svc_name}] {bad_seq_attr} spans had name/demo.seq mismatch (expected span-<i> with demo.seq=<i>)"
            )
        if expected_spans is not None and expected_spans > 0 and not bad_seq_attr:
            missing_seqs = set(range(expected_spans)) - seen_seqs
            if missing_seqs:
                sample = sorted(missing_seqs)[:10]
                errors.append(
                    f"[{svc_name}] missing span sequence numbers (first 10): {sample}"
                )

    # --- Verify Metrics ---
    if not skip_metrics:
        req_counter = telemetry.counters.get("demo.requests")
        lat_hist = telemetry.histograms.get("demo.latency_ms")

        req_total = int(round(req_counter.total())) if req_counter else 0
        lat_count = int(round(lat_hist.total())) if lat_hist else 0
        summary["demo.requests"] = req_total
        summary["demo.latency_ms.count"] = lat_count

        if req_counter is None or req_counter.data_points == 0:
            errors.append(f"[{svc_name}] missing Counter metric 'demo.requests'")
        else:
            if not req_counter.is_monotonic:
                errors.append(f"[{svc_name}] 'demo.requests' is not marked monotonic")
            if expected_metrics is not None and req_total != expected_metrics:
                errors.append(
                    f"[{svc_name}] 'demo.requests' sum mismatch: expected {expected_metrics}, got {req_total}"
                )
            if min_metrics is not None and req_total < min_metrics:
                errors.append(
                    f"[{svc_name}] 'demo.requests' sum below minimum: expected >= {min_metrics}, got {req_total}"
                )
            has_expected_attrs = any(
                a.get("http.method") == "GET"
                and (expected_lang is None or a.get("demo.lang") == expected_lang)
                and "demo.lang" in a
                for a in req_counter.seen_attrs
            )
            if not has_expected_attrs:
                errors.append(
                    f"[{svc_name}] 'demo.requests' missing required attributes (demo.lang={expected_lang or '<any>'}, http.method='GET')"
                )

        if lat_hist is None or lat_hist.data_points == 0:
            errors.append(f"[{svc_name}] missing Histogram metric 'demo.latency_ms'")
        else:
            if expected_metrics is not None and lat_count != expected_metrics:
                errors.append(
                    f"[{svc_name}] 'demo.latency_ms' count mismatch: expected {expected_metrics}, got {lat_count}"
                )
            if min_metrics is not None and lat_count < min_metrics:
                errors.append(
                    f"[{svc_name}] 'demo.latency_ms' count below minimum: expected >= {min_metrics}, got {lat_count}"
                )
            if lat_count > 0 and lat_hist.total_hist_sum() <= 0.0:
                errors.append(
                    f"[{svc_name}] 'demo.latency_ms' histogram sum expected > 0, got {lat_hist.total_hist_sum()}"
                )
            has_expected_attrs = any(
                a.get("http.method") == "GET"
                and (expected_lang is None or a.get("demo.lang") == expected_lang)
                and "demo.lang" in a
                for a in lat_hist.seen_attrs
            )
            if not has_expected_attrs:
                errors.append(
                    f"[{svc_name}] 'demo.latency_ms' missing required attributes (demo.lang={expected_lang or '<any>'}, http.method='GET')"
                )

    # --- Verify Logs ---
    logs = telemetry.logs
    summary["logs"] = len(logs)
    if not skip_logs:
        if expected_logs is not None and len(logs) != expected_logs:
            errors.append(
                f"[{svc_name}] log count mismatch: expected {expected_logs}, got {len(logs)}"
            )
        if min_logs is not None and len(logs) < min_logs:
            errors.append(
                f"[{svc_name}] log count below minimum: expected >= {min_logs}, got {len(logs)}"
            )

        bad_event_name = 0
        bad_severity = 0
        bad_body = 0
        bad_lang_attr = 0
        bad_ts = 0

        for rec in logs:
            attrs = decode_attrs(rec.get("attributes"))
            event_name = rec.get("eventName") or attrs.get("event.name")
            if event_name != "demo.log":
                bad_event_name += 1

            if not is_severity_info(rec):
                bad_severity += 1

            body = decode_any_value(rec.get("body"))
            if not isinstance(body, str) or not body.startswith("hello from "):
                bad_body += 1
            elif expected_lang is not None and f"hello from {expected_lang} " not in body:
                bad_body += 1

            if expected_lang is not None and attrs.get("demo.lang") != expected_lang:
                bad_lang_attr += 1
            elif expected_lang is None and "demo.lang" not in attrs:
                bad_lang_attr += 1

            ts = max(
                to_int(rec.get("timeUnixNano")),
                to_int(rec.get("observedTimeUnixNano")),
            )
            if ts <= 0:
                bad_ts += 1

        if bad_event_name:
            errors.append(
                f"[{svc_name}] {bad_event_name} logs missing event_name='demo.log'"
            )
        if bad_severity:
            errors.append(f"[{svc_name}] {bad_severity} logs did not have severity INFO")
        if bad_body:
            errors.append(
                f"[{svc_name}] {bad_body} logs had unexpected body (expected 'hello from <lang> <i>')"
            )
        if bad_lang_attr:
            errors.append(
                f"[{svc_name}] {bad_lang_attr} logs had missing or wrong 'demo.lang' attribute"
            )
        if bad_ts:
            errors.append(f"[{svc_name}] {bad_ts} logs had zero/missing timestamp")

    summary["ok"] = len(errors) == 0
    return errors, summary


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify OpenTelemetry Collector JSON lines output for OTLP-MMAP v2 E2E tests."
    )
    parser.add_argument(
        "--file",
        required=True,
        type=Path,
        help="Path to OTel Collector file exporter JSON lines output (e.g. otlp-output.json).",
    )
    parser.add_argument(
        "--services",
        required=True,
        help="Comma-separated list of required service.name values (e.g. demo-rust,demo-java,demo-go,demo-python,demo-nodejs).",
    )
    parser.add_argument(
        "--lang",
        default=None,
        help="Explicit expected demo.lang value when service.name does not follow demo-<lang>.",
    )
    parser.add_argument(
        "--expected-spans",
        type=int,
        default=None,
        help="Exact expected span count per service.",
    )
    parser.add_argument(
        "--min-spans",
        type=int,
        default=None,
        help="Minimum expected span count per service (e.g. for sustained mode).",
    )
    parser.add_argument(
        "--expected-metrics",
        type=int,
        default=None,
        help="Exact expected demo.requests sum and demo.latency_ms count per service.",
    )
    parser.add_argument(
        "--min-metrics",
        type=int,
        default=None,
        help="Minimum expected demo.requests sum and demo.latency_ms count per service.",
    )
    parser.add_argument(
        "--expected-logs",
        type=int,
        default=None,
        help="Exact expected log record count per service.",
    )
    parser.add_argument(
        "--min-logs",
        type=int,
        default=None,
        help="Minimum expected log record count per service.",
    )
    parser.add_argument(
        "--skip-spans", action="store_true", help="Do not verify spans."
    )
    parser.add_argument(
        "--skip-metrics",
        action="store_true",
        help="Do not verify metrics (e.g. SIGKILL crash test where staged 0x02 metrics are optional).",
    )
    parser.add_argument(
        "--skip-logs", action="store_true", help="Do not verify logs."
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Output machine-readable JSON summary to stdout.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    # Apply contract defaults when neither exact nor min was given for a signal.
    expected_spans = args.expected_spans
    if expected_spans is None and args.min_spans is None and not args.skip_spans:
        expected_spans = 50
    expected_metrics = args.expected_metrics
    if expected_metrics is None and args.min_metrics is None and not args.skip_metrics:
        expected_metrics = 100
    expected_logs = args.expected_logs
    if expected_logs is None and args.min_logs is None and not args.skip_logs:
        expected_logs = 50

    if not args.file.is_file():
        print(f"ERROR: OTLP output file not found: {args.file}", file=sys.stderr)
        return 1

    services_map, total_lines, parse_errors = parse_otlp_file(args.file)
    requested_services = [s.strip() for s in args.services.split(",") if s.strip()]

    all_errors: list[str] = []
    summaries: list[dict[str, Any]] = []

    if total_lines == 0:
        all_errors.append(f"OTLP output file is empty: {args.file}")

    for svc in requested_services:
        lang = infer_lang(svc, args.lang)
        svc_errors, svc_summary = verify_service(
            svc,
            services_map.get(svc),
            expected_lang=lang,
            expected_spans=expected_spans,
            min_spans=args.min_spans,
            expected_metrics=expected_metrics,
            min_metrics=args.min_metrics,
            expected_logs=expected_logs,
            min_logs=args.min_logs,
            skip_spans=args.skip_spans,
            skip_metrics=args.skip_metrics,
            skip_logs=args.skip_logs,
        )
        all_errors.extend(svc_errors)
        summaries.append(svc_summary)

    if args.json_summary:
        print(
            json.dumps(
                {
                    "file": str(args.file),
                    "total_lines": total_lines,
                    "parse_errors": parse_errors,
                    "discovered_services": sorted(services_map.keys()),
                    "results": summaries,
                    "errors": all_errors,
                    "passed": len(all_errors) == 0,
                },
                indent=2,
            )
        )
    else:
        print(
            f"OTLP Verification ({args.file}, {total_lines} JSON lines, services found: {sorted(services_map.keys())})"
        )
        print(
            f"{'Service':<18} {'Spans':>8} {'Requests':>10} {'HistCnt':>10} {'Logs':>8} {'Status':>8}"
        )
        print("-" * 68)
        for s in summaries:
            status = "PASS" if s["ok"] else "FAIL"
            print(
                f"{s['service']:<18} {s['spans']:>8} {s['demo.requests']:>10} "
                f"{s['demo.latency_ms.count']:>10} {s['logs']:>8} {status:>8}"
            )
        if all_errors:
            print("\nVerification Failures:", file=sys.stderr)
            for err in all_errors:
                print(f"  - {err}", file=sys.stderr)

    return 0 if not all_errors else 1


if __name__ == "__main__":
    sys.exit(main())
