#!/usr/bin/env python3
"""OpenTelemetry Specification RFC 2119 MUST-Only Compliance Auditor.

Parses the live upstream OpenTelemetry Specification (and optionally
``opentelemetry-proto``, ``semantic-conventions``, and
``opentelemetry-configuration``) into a line-indexed inventory of RFC 2119
requirement clauses, distinguishing:

  * **Unconditional MUST** (``MUST``, ``MUST NOT``, ``REQUIRED``, ``SHALL``,
    ``SHALL NOT`` without an explicit gating condition),
  * **Conditional MUST** (``MUST`` / ``MUST NOT`` gated by a condition such as
    *"If an SDK provides..."*, *"When configured..."*, etc.),
  * **SHOULD / RECOMMENDED** (``SHOULD``, ``SHOULD NOT``, ``RECOMMENDED`` —
    optional behavioral guidance, NOT spec compliance failures), and
  * **MAY / OPTIONAL** (``MAY``, ``OPTIONAL`` — implementation-defined choices).

Using that live specification index, this tool audits:

  1. ``tests/equivalence/conformance.yaml`` — verifies every ``spec_url``
     resolves to a real file and GitHub heading anchor, flags any
     ``upstream_sdk_spec_violation`` citing only ``SHOULD``/``MAY``/unspecified
     behavior, and flags any ``spec_optional_or_should`` citing an unconditional
     ``MUST`` clause without justification.
  2. ``rust/crates/otlp-mmap-equivalence/src/diff.rs`` — scans normative
     ``assert_norm(...)`` checks for wording or assertions that mislabel
     ``SHOULD``/``MAY``/unspecified spec behavior as normative ``MUST`` failures.
  3. ``design/OTEL_SDK_COMPLIANCE_AUDIT.md`` and ``docs/sdk-conformance.md`` —
     detects conflation of ``MUST`` with ``SHOULD``/``MAY`` in compliance
     verdicts and legends.

It can also export the full extracted RFC 2119 clause inventory (JSON or
Markdown) via ``--dump-clauses`` to drive exhaustive SDK compliance reviews.

Examples:
    python3 scripts/audit_otel_spec_compliance.py \\
        --spec-dir /tmp/otel-spec-audit

    python3 scripts/audit_otel_spec_compliance.py \\
        --spec-dir /tmp/otel-spec-audit \\
        --proto-dir /tmp/otel-spec-audit-extras/opentelemetry-proto \\
        --semconv-dir /tmp/otel-spec-audit-extras/semantic-conventions \\
        --config-dir /tmp/otel-spec-audit-extras/opentelemetry-configuration \\
        --dump-clauses /tmp/must-inventory.json
"""

from __future__ import annotations

import argparse
import enum
import json
import pathlib
import re
import sys
from dataclasses import asdict, dataclass, field
from typing import Any

try:
    import yaml  # type: ignore[import-untyped]
except ImportError as exc:  # pragma: no cover - surfaced clearly at runtime
    yaml = None  # type: ignore[assignment]
    _YAML_IMPORT_ERROR = exc
else:
    _YAML_IMPORT_ERROR = None

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# RFC 2119 keywords matched strictly in uppercase (per RFC 2119 / OTel spec convention).
# Multi-word negative forms MUST precede single-word forms in alternation.
RFC2119_RE = re.compile(
    r"\b(MUST NOT|SHALL NOT|SHOULD NOT|MUST|REQUIRED|SHALL|SHOULD|RECOMMENDED|MAY|OPTIONAL)\b"
)

MUST_KEYWORDS = frozenset({"MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT"})
SHOULD_KEYWORDS = frozenset({"SHOULD", "SHOULD NOT", "RECOMMENDED"})
MAY_KEYWORDS = frozenset({"MAY", "OPTIONAL"})

# Patterns indicating a conditional trigger gating a MUST requirement.
CONDITIONAL_LEAD_RE = re.compile(
    r"(?i)^\s*(?:[-*+]\s+|\d+\.\s+)?"
    r"(?:if\b|when\b|where\b|unless\b|in case\b|provided\b|only if\b|"
    r"for\s+(?:an?\s+|the\s+)?(?:sdks?|implementations?|exporters?|processors?|readers?|instruments?)\s+that\b|"
    r"for\s+synchronous\b|for\s+asynchronous\b|for\s+root\b|for\s+non-|for\s+each\s+.*?\bif\b)"
)

CONDITIONAL_INLINE_RE = re.compile(
    r"(?i)\b("
    r"if\s+(?:an?\s+|the\s+|such\s+|this\s+|it\s+|neither\s+|both\s+|any\s+|no\s+|configured|supported|provided|implemented|enabled|disabled|used|set|present|unspecified|missing|empty|zero|negative|non-)"
    r"|when\s+(?:an?\s+|the\s+|using|configured|creating|calling|invoking|emitting|exporting|receiving|recording|setting|adding|ending|exceeding|overflow|updating|merging|provided|enabled|disabled|set|used)"
    r"|unless\s+"
    r"|only\s+if\s+"
    r"|only\s+when\s+"
    r"|in\s+case\s+(?:of|where|the|a|an)\b"
    r"|provided\s+that\b"
    r"|where\s+supported\b"
    r")"
)

HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
FENCE_RE = re.compile(r"^\s*(```|~~~)")
SPEC_URL_RE = re.compile(
    r"^https://github\.com/open-telemetry/([^/]+)/blob/[^/]+/([^#]+?)(?:#(.+))?$"
)

# Patterns for known SHOULD/MAY/unspecified OTel behaviors that must NOT be
# asserted as normative MUST failures in diff.rs or compliance docs.
NON_MUST_ASSERTION_PATTERNS: list[tuple[str, re.Pattern[str], str]] = [
    (
        "nan_or_non_finite_handling",
        re.compile(
            r"(?i)\b(?:nan|non-finite)\b[^.;]*\bMUST\s+(?:be\s+)?(?:ignored|discarded|dropped|rejected)\b"
        ),
        "OTel Metrics SDK leaves NaN/Inf input handling unspecified/MAY for Sum & Gauge "
        "(metrics/sdk.md#numerical-limits-handling) and SHOULD discard for Histograms "
        "(metrics/sdk.md#histogram-aggregations); only 'MUST NOT cause exceptions' is MUST.",
    ),
    (
        "negative_histogram_sum",
        re.compile(
            r"(?i)\b(?:histogram|exponential histogram)\s+sum\b.*\bMUST\b"
        ),
        "OTel Metrics SDK (metrics/sdk.md#histogram-aggregations) and metrics.proto state "
        "histogram sum SHOULD NOT be collected when negative values are recorded (SHOULD NOT, not MUST).",
    ),
    (
        "error_status_overwrite_must",
        re.compile(
            r"(?i)\blatest\s+error\s+description\s+must\s+win\b"
        ),
        "OTel Trace API (trace/api.md#set-status) leaves repeated Error-to-Error status "
        "description overwrite behavior unspecified (optional behavioral difference, not MUST).",
    ),
    (
        "ok_status_finality_must",
        re.compile(
            r"(?i)\b(?:ok\s+must\s+take\s+precedence|unset\s+must\s+not\s+overwrite)\b"
        ),
        "OTel Trace API (trace/api.md#set-status) specifies 'An attempt to set value Unset SHOULD "
        "be ignored' and 'When span status is set to Ok it SHOULD be considered final and any "
        "further attempts to change it SHOULD be ignored' (SHOULD, not MUST). Only ignoring "
        "Description for non-Error status codes is MUST.",
    ),
    (
        "exemplar_aligned_reservoir_must",
        re.compile(
            r"(?i)\balignedhistogrambucketexemplarreservoir\s+must\s+retain\b"
        ),
        "OTel Metrics SDK (metrics/sdk.md#exemplar-defaults) states multi-bucket ExplicitBucketHistogram "
        "SHOULD use AlignedHistogramBucketExemplarReservoir (SHOULD, not MUST; reservoir defaults MAY "
        "even change in minor versions).",
    ),
    (
        "exemplar_cumulative_reset_must",
        re.compile(
            r"(?i)\bexemplars?\s+must\s+reset\b"
        ),
        "OTel Metrics SDK (metrics/sdk.md#simplefixedsizeexemplarreservoir & #exemplarreservoir) "
        "states stateful sampling computation SHOULD be reset every collection cycle and reported "
        "exemplars SHOULD fall within point start/stop timestamps (SHOULD, not MUST).",
    ),
]


class Rfc2119Level(str, enum.Enum):
    """RFC 2119 requirement strength classification."""

    MUST = "MUST"
    SHOULD = "SHOULD"
    MAY = "MAY"


@dataclass(frozen=True)
class SpecClause:
    """Single RFC 2119 requirement clause extracted from a specification file."""

    repo: str
    file: str
    line: int
    heading: str
    anchor: str
    level: Rfc2119Level
    keywords: tuple[str, ...]
    is_conditional: bool
    condition_hint: str
    text: str

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["level"] = self.level.value
        d["keywords"] = list(self.keywords)
        return d


@dataclass
class SpecSection:
    """Markdown heading section with its resolved GitHub anchor and extracted clauses."""

    repo: str
    file: str
    heading: str
    anchor: str
    heading_level: int
    start_line: int
    end_line: int
    parent_anchor: str | None = None
    clauses: list[SpecClause] = field(default_factory=list)

    @property
    def must_clauses(self) -> list[SpecClause]:
        return [c for c in self.clauses if c.level == Rfc2119Level.MUST]

    @property
    def unconditional_must_clauses(self) -> list[SpecClause]:
        return [
            c
            for c in self.clauses
            if c.level == Rfc2119Level.MUST and not c.is_conditional
        ]

    @property
    def conditional_must_clauses(self) -> list[SpecClause]:
        return [
            c for c in self.clauses if c.level == Rfc2119Level.MUST and c.is_conditional
        ]

    @property
    def should_clauses(self) -> list[SpecClause]:
        return [c for c in self.clauses if c.level == Rfc2119Level.SHOULD]

    @property
    def may_clauses(self) -> list[SpecClause]:
        return [c for c in self.clauses if c.level == Rfc2119Level.MAY]


@dataclass(frozen=True)
class AuditFinding:
    """Single compliance audit finding emitted by the verifier."""

    severity: str  # "ERROR", "WARNING", "INFO"
    code: str
    target: str
    message: str
    evidence: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def github_slug(heading: str, seen: dict[str, int]) -> str:
    """Compute a GitHub-compatible Markdown heading anchor slug.

    Matches GitHub's ``github-slugger`` behavior: strips Markdown link targets,
    images, inline HTML tags, and formatting markers, lowercases text, removes
    punctuation except word characters/hyphens/spaces, converts spaces to ``-``,
    and appends ``-1``, ``-2``, ... for duplicate headings within the same file.
    """
    text = re.sub(r"!\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = text.replace("`", "").replace("*", "")
    text = text.strip().lower()
    # Preserve letters, digits, underscores, hyphens, and spaces; strip other punctuation.
    text = re.sub(r"[^\w\s-]", "", text, flags=re.UNICODE)
    text = text.replace(" ", "-")
    count = seen.get(text, 0)
    seen[text] = count + 1
    return f"{text}-{count}" if count > 0 else text


def classify_keywords(keywords: list[str]) -> Rfc2119Level:
    """Return the strongest RFC 2119 level among matched uppercase keywords."""
    if any(k in MUST_KEYWORDS for k in keywords):
        return Rfc2119Level.MUST
    if any(k in SHOULD_KEYWORDS for k in keywords):
        return Rfc2119Level.SHOULD
    return Rfc2119Level.MAY


def detect_condition(sentence: str, parent_context: str = "") -> tuple[bool, str]:
    """Detect whether a requirement clause is gated by an explicit condition."""
    if parent_context and CONDITIONAL_LEAD_RE.search(parent_context):
        return True, f"parent: {parent_context[:100].strip()}"
    m_lead = CONDITIONAL_LEAD_RE.search(sentence)
    if m_lead:
        return True, m_lead.group(0).strip()
    m_inline = CONDITIONAL_INLINE_RE.search(sentence)
    if m_inline:
        return True, m_inline.group(1).strip()
    return False, ""


def split_sentences(paragraph: str) -> list[str]:
    """Split a cleaned paragraph into sentences without breaking common abbreviations."""
    # Protect common abbreviations and version numbers temporarily.
    protected = paragraph
    abbrevs = [
        ("e.g.", "E_G_DOT"),
        ("i.e.", "I_E_DOT"),
        ("etc.", "ETC_DOT"),
        ("vs.", "VS_DOT"),
        ("Ref.", "REF_DOT"),
    ]
    for orig, token in abbrevs:
        protected = protected.replace(orig, token)

    # Split on sentence-ending punctuation followed by whitespace + uppercase/backtick/quote/bracket.
    parts = re.split(r"(?<=[.!?])\s+(?=[A-Z`\"'\[(\*])", protected)
    restored: list[str] = []
    for part in parts:
        for orig, token in abbrevs:
            part = part.replace(token, orig)
        cleaned = re.sub(r"\s+", " ", part).strip()
        if cleaned:
            restored.append(cleaned)
    return restored


def strip_markdown_noise(text: str) -> str:
    """Clean Markdown link targets while keeping link labels readable."""
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"\[([^\]]+)\]\[[^\]]*\]", r"\1", text)
    return re.sub(r"\s+", " ", text).strip()


def parse_markdown_file(
    repo: str, rel_path: str, content: str
) -> tuple[dict[str, SpecSection], list[SpecClause]]:
    """Parse a Markdown specification file into sections and RFC 2119 clauses."""
    lines = content.splitlines()
    seen_slugs: dict[str, int] = {}
    heading_order: list[SpecSection] = []

    # First pass: collect headings (ignoring fenced code blocks and HTML comments).
    in_fence = False
    in_html_comment = False
    for idx, line in enumerate(lines, 1):
        stripped = line.strip()
        if not in_fence:
            if in_html_comment:
                if "-->" in line:
                    in_html_comment = False
                continue
            if stripped.startswith("<!--") and "-->" not in line:
                in_html_comment = True
                continue
        if FENCE_RE.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = HEADING_RE.match(line)
        if m:
            level = len(m.group(1))
            title = m.group(2).strip()
            slug = github_slug(title, seen_slugs)
            heading_order.append(
                SpecSection(
                    repo=repo,
                    file=rel_path,
                    heading=title,
                    anchor=slug,
                    heading_level=level,
                    start_line=idx,
                    end_line=len(lines),
                )
            )

    # Compute hierarchical end_line and parent_anchor for each heading.
    for i, sec in enumerate(heading_order):
        for j in range(i - 1, -1, -1):
            if heading_order[j].heading_level < sec.heading_level:
                sec.parent_anchor = heading_order[j].anchor
                break
        for j in range(i + 1, len(heading_order)):
            if heading_order[j].heading_level <= sec.heading_level:
                sec.end_line = heading_order[j].start_line - 1
                break

    # Map every line number to its innermost enclosing section.
    line_to_section: list[SpecSection | None] = [None] * (len(lines) + 1)
    for sec in heading_order:
        for ln in range(sec.start_line, sec.end_line + 1):
            line_to_section[ln] = sec

    # Second pass: group paragraphs & list items and extract RFC 2119 clauses.
    all_clauses: list[SpecClause] = []
    in_fence = False
    in_html_comment = False

    # Stack of (indent, text) to propagate conditional lead-ins like "If an SDK provides a way to:".
    # Non-list lead-in paragraphs use indent -1 so top-level list items (indent 0) inherit them.
    context_stack: list[tuple[int, str]] = []
    buf_lines: list[tuple[int, str]] = []
    buf_indent: int = 0
    buf_is_list: bool = False

    def flush_buffer() -> None:
        nonlocal buf_lines, buf_indent, buf_is_list, context_stack
        if not buf_lines:
            return
        start_ln = buf_lines[0][0]
        raw_text = " ".join(s.strip() for _, s in buf_lines)
        cleaned = strip_markdown_noise(raw_text)

        effective_indent = buf_indent if buf_is_list else buf_indent - 1

        # Pop contexts at >= current effective indent.
        while context_stack and context_stack[-1][0] >= effective_indent:
            context_stack.pop()
        parent_ctx = " ".join(ctx for _, ctx in context_stack)

        # If this paragraph/bullet ends with ':' and starts conditionally, push it onto stack.
        if cleaned.endswith(":") and CONDITIONAL_LEAD_RE.search(cleaned):
            context_stack.append((effective_indent, cleaned))

        sec = line_to_section[start_ln]
        heading = sec.heading if sec else ""
        anchor = sec.anchor if sec else ""

        for sent in split_sentences(cleaned):
            kws = RFC2119_RE.findall(sent)
            if not kws:
                continue
            level = classify_keywords(kws)
            is_cond, cond_hint = detect_condition(sent, parent_ctx)
            clause = SpecClause(
                repo=repo,
                file=rel_path,
                line=start_ln,
                heading=heading,
                anchor=anchor,
                level=level,
                keywords=tuple(kws),
                is_conditional=is_cond,
                condition_hint=cond_hint,
                text=sent,
            )
            all_clauses.append(clause)
            # Attach clause to all enclosing sections covering start_ln.
            for candidate_sec in heading_order:
                if candidate_sec.start_line <= start_ln <= candidate_sec.end_line:
                    candidate_sec.clauses.append(clause)

        buf_lines = []

    for idx, line in enumerate(lines, 1):
        stripped = line.strip()
        if not in_fence:
            if in_html_comment:
                if "-->" in line:
                    in_html_comment = False
                continue
            if stripped.startswith("<!--"):
                flush_buffer()
                if "-->" not in line:
                    in_html_comment = True
                continue
        if FENCE_RE.match(line):
            flush_buffer()
            in_fence = not in_fence
            continue
        if in_fence:
            continue

        if not stripped:
            flush_buffer()
            continue

        if HEADING_RE.match(line):
            flush_buffer()
            context_stack = []
            continue

        # Table rows: treat each table row independently.
        if stripped.startswith("|") and stripped.endswith("|"):
            flush_buffer()
            if not re.match(r"^\|[\s:|-]+\|$", stripped):
                buf_indent = len(line) - len(line.lstrip())
                buf_is_list = False
                buf_lines = [(idx, stripped)]
                flush_buffer()
            continue

        # New bullet/list item starts a fresh clause buffer.
        list_m = re.match(r"^(\s*)(?:[-*+]|\d+\.)\s+(.*)$", line)
        if list_m:
            flush_buffer()
            buf_indent = len(list_m.group(1))
            buf_is_list = True
            buf_lines = [(idx, list_m.group(2))]
            continue

        # Blockquote line.
        bq_m = re.match(r"^(\s*)>\s?(.*)$", line)
        if bq_m:
            if not buf_lines:
                buf_indent = len(bq_m.group(1))
                buf_is_list = False
            buf_lines.append((idx, bq_m.group(2)))
            continue

        # Continuation line of existing paragraph/bullet, or start of plain paragraph.
        if not buf_lines:
            buf_indent = len(line) - len(line.lstrip())
            buf_is_list = False
        buf_lines.append((idx, stripped))

    flush_buffer()
    sections_by_anchor = {sec.anchor: sec for sec in heading_order}
    return sections_by_anchor, all_clauses


def parse_proto_file(repo: str, rel_path: str, content: str) -> list[SpecClause]:
    """Extract RFC 2119 clauses from comment blocks in a ``.proto`` file."""
    clauses: list[SpecClause] = []
    comment_buf: list[tuple[int, str]] = []
    current_msg = ""

    def flush() -> None:
        nonlocal comment_buf
        if not comment_buf:
            return
        start_ln = comment_buf[0][0]
        paragraph = " ".join(text for _, text in comment_buf)
        for sent in split_sentences(paragraph):
            kws = RFC2119_RE.findall(sent)
            if not kws:
                continue
            level = classify_keywords(kws)
            is_cond, cond_hint = detect_condition(sent)
            clauses.append(
                SpecClause(
                    repo=repo,
                    file=rel_path,
                    line=start_ln,
                    heading=current_msg,
                    anchor="",
                    level=level,
                    keywords=tuple(kws),
                    is_conditional=is_cond,
                    condition_hint=cond_hint,
                    text=sent,
                )
            )
        comment_buf = []

    for idx, line in enumerate(content.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("//"):
            body = stripped[2:].strip()
            if not body:
                flush()
            else:
                comment_buf.append((idx, body))
        else:
            flush()
            m = re.match(r"^(?:message|enum)\s+([A-Za-z0-9_]+)", stripped)
            if m:
                current_msg = m.group(1)
    flush()
    return clauses


class SpecIndex:
    """In-memory index of upstream OpenTelemetry specification repositories."""

    def __init__(self) -> None:
        self.repo_roots: dict[str, pathlib.Path] = {}
        self.sections: dict[tuple[str, str], dict[str, SpecSection]] = {}
        self.clauses: list[SpecClause] = []
        self.file_clauses: dict[tuple[str, str], list[SpecClause]] = {}

    def index_repo(self, repo_name: str, root: pathlib.Path, subdirs: tuple[str, ...] = ()) -> None:
        root = root.resolve()
        if not root.is_dir():
            raise FileNotFoundError(f"Spec repo directory not found: {root}")
        self.repo_roots[repo_name] = root
        search_roots = [root / s for s in subdirs if (root / s).is_dir()] if subdirs else [root]
        for base in search_roots:
            for path in sorted(base.rglob("*")):
                if not path.is_file():
                    continue
                rel = path.relative_to(root).as_posix()
                if path.suffix == ".md":
                    secs, cls = parse_markdown_file(
                        repo_name, rel, path.read_text(encoding="utf-8", errors="replace")
                    )
                    self.sections[(repo_name, rel)] = secs
                    self.file_clauses[(repo_name, rel)] = cls
                    self.clauses.extend(cls)
                elif path.suffix == ".proto":
                    cls = parse_proto_file(
                        repo_name, rel, path.read_text(encoding="utf-8", errors="replace")
                    )
                    self.file_clauses[(repo_name, rel)] = cls
                    self.clauses.extend(cls)

    def resolve_url(
        self, url: str
    ) -> tuple[str, str, str, str | None, SpecSection | None, list[SpecClause]]:
        """Resolve an upstream GitHub ``spec_url`` against indexed repositories.

        Returns ``(status, repo, rel_path, anchor, section, clauses)`` where
        ``status`` is one of: ``"ok"``, ``"unparseable"``, ``"unindexed_repo"``,
        ``"missing_file"``, ``"missing_anchor"``.
        """
        m = SPEC_URL_RE.match(url.strip())
        if not m:
            return ("unparseable", "", "", None, None, [])
        repo, rel_path, anchor = m.group(1), m.group(2), m.group(3)
        if repo not in self.repo_roots:
            return ("unindexed_repo", repo, rel_path, anchor, None, [])
        full_path = self.repo_roots[repo] / rel_path
        if not full_path.is_file():
            return ("missing_file", repo, rel_path, anchor, None, [])
        if rel_path.endswith(".md") and anchor:
            secs = self.sections.get((repo, rel_path), {})
            if anchor not in secs:
                return ("missing_anchor", repo, rel_path, anchor, None, [])
            sec = secs[anchor]
            return ("ok", repo, rel_path, anchor, sec, sec.clauses)
        return (
            "ok",
            repo,
            rel_path,
            anchor,
            None,
            self.file_clauses.get((repo, rel_path), []),
        )

    def summary_stats(self) -> dict[str, Any]:
        by_repo: dict[str, dict[str, int]] = {}
        for c in self.clauses:
            bucket = by_repo.setdefault(
                c.repo,
                {
                    "unconditional_must": 0,
                    "conditional_must": 0,
                    "should": 0,
                    "may": 0,
                    "total": 0,
                },
            )
            bucket["total"] += 1
            if c.level == Rfc2119Level.MUST:
                key = "conditional_must" if c.is_conditional else "unconditional_must"
                bucket[key] += 1
            elif c.level == Rfc2119Level.SHOULD:
                bucket["should"] += 1
            else:
                bucket["may"] += 1
        return by_repo


def _load_yaml(path: pathlib.Path) -> Any:
    if yaml is None:  # pragma: no cover
        raise RuntimeError(
            "PyYAML is required to parse conformance.yaml. Install pyyaml."
        ) from _YAML_IMPORT_ERROR
    return yaml.safe_load(path.read_text(encoding="utf-8"))


# Regex heuristics to check whether a quirk explanation cites MUST vs SHOULD/MAY.
_EXPLANATION_CITES_SHOULD_OR_MAY_RE = re.compile(
    r"\b(SHOULD NOT|SHOULD|RECOMMENDED|MAY|OPTIONAL)\b|leaves?\s+.*\bunspecified\b",
    re.IGNORECASE,
)
_EXPLANATION_CITES_MUST_RE = re.compile(
    r"\b(MUST NOT|MUST|REQUIRED|SHALL NOT|SHALL)\b"
)


def audit_conformance_yaml(
    index: SpecIndex, conformance_path: pathlib.Path
) -> list[AuditFinding]:
    """Audit every quirk in ``tests/equivalence/conformance.yaml`` against live spec clauses."""
    findings: list[AuditFinding] = []
    if not conformance_path.is_file():
        findings.append(
            AuditFinding(
                severity="ERROR",
                code="MISSING_CONFORMANCE_YAML",
                target=str(conformance_path),
                message="conformance.yaml does not exist",
            )
        )
        return findings

    data = _load_yaml(conformance_path)
    quirks = data.get("quirks", []) if isinstance(data, dict) else []

    for q in quirks:
        qid = str(q.get("id", "<unknown>"))
        classification = str(q.get("classification", ""))
        spec_url = str(q.get("spec_url", ""))
        explanation = str(q.get("explanation", ""))
        spec_ref = str(q.get("spec_reference", ""))
        target = f"{conformance_path.name}#{qid}"

        status, repo, rel_path, anchor, section, clauses = index.resolve_url(spec_url)
        if status == "unparseable":
            findings.append(
                AuditFinding(
                    severity="ERROR",
                    code="BROKEN_SPEC_URL",
                    target=target,
                    message=f"spec_url is not a valid GitHub open-telemetry blob URL: {spec_url}",
                )
            )
            continue
        if status == "unindexed_repo":
            findings.append(
                AuditFinding(
                    severity="INFO",
                    code="UNINDEXED_EXTERNAL_REPO",
                    target=target,
                    message=(
                        f"External repo '{repo}' not indexed locally; pass its checkout "
                        f"directory to verify '{rel_path}#{anchor or ''}'."
                    ),
                )
            )
            continue
        if status == "missing_file":
            findings.append(
                AuditFinding(
                    severity="ERROR",
                    code="BROKEN_SPEC_URL",
                    target=target,
                    message=f"spec_url points to missing file '{rel_path}' in '{repo}'",
                    evidence=spec_url,
                )
            )
            continue
        if status == "missing_anchor":
            available = list(index.sections.get((repo, rel_path), {}).keys())
            close = [a for a in available if anchor and (anchor[:6] in a or a[:6] in anchor)][:5]
            findings.append(
                AuditFinding(
                    severity="ERROR",
                    code="BROKEN_SPEC_ANCHOR",
                    target=target,
                    message=(
                        f"spec_url anchor '#{anchor}' does not exist in '{repo}/{rel_path}' "
                        f"(closest: {close})"
                    ),
                    evidence=spec_url,
                )
            )
            continue

        must_clauses = [c for c in clauses if c.level == Rfc2119Level.MUST]
        should_clauses = [c for c in clauses if c.level == Rfc2119Level.SHOULD]
        may_clauses = [c for c in clauses if c.level == Rfc2119Level.MAY]

        if classification == "upstream_sdk_spec_violation":
            # Rule 1: A violation MUST be backed by at least one MUST clause in the cited section
            # (or, for a normative definition subsection with 0 SHOULD/MAY clauses such as
            # metrics/sdk.md#sum-aggregation, an unconditional MUST in its immediate parent section).
            parent_has_must = False
            if (
                not must_clauses
                and not should_clauses
                and not may_clauses
                and section is not None
                and section.parent_anchor is not None
            ):
                parent_sec = index.sections.get((repo, rel_path), {}).get(
                    section.parent_anchor
                )
                if parent_sec is not None and parent_sec.must_clauses:
                    parent_has_must = True

            if not must_clauses and not parent_has_must and section is not None:
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="VIOLATION_CITES_NON_MUST_SECTION",
                        target=target,
                        message=(
                            f"Classified as 'upstream_sdk_spec_violation', but cited section "
                            f"'{rel_path}#{anchor}' contains 0 RFC 2119 MUST clauses "
                            f"(SHOULD={len(should_clauses)}, MAY={len(may_clauses)})."
                        ),
                        evidence=f"{spec_ref} -> {spec_url}",
                    )
                )
            # Rule 2: Flag if the explanation itself explicitly relies on MAY/SHOULD/unspecified
            # without citing an enforceable MUST violation.
            has_should_may_text = bool(_EXPLANATION_CITES_SHOULD_OR_MAY_RE.search(explanation))
            has_must_text = bool(_EXPLANATION_CITES_MUST_RE.search(explanation))
            if has_should_may_text and not has_must_text:
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="VIOLATION_EXPLANATION_CITES_NON_MUST",
                        target=target,
                        message=(
                            "Classified as 'upstream_sdk_spec_violation', but explanation "
                            "only cites SHOULD/MAY/unspecified behavior and no MUST clause."
                        ),
                        evidence=explanation,
                    )
                )
            # Rule 3: Specifically flag wildcard View globbing case-sensitivity claims
            # because metrics/sdk.md#instrument-selection-criteria makes wildcard matching MAY.
            if (
                rel_path == "specification/metrics/sdk.md"
                and anchor == "instrument-selection-criteria"
                and "wildcard" in explanation.lower()
            ):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="VIOLATION_CITES_OPTIONAL_WILDCARD",
                        target=target,
                        message=(
                            "metrics/sdk.md#instrument-selection-criteria explicitly states "
                            "'the SDK MAY support wildcard pattern matching' (line 307) and "
                            "imposes NO MUST requirement for case-insensitive wildcard matching; "
                            "reclassify as 'spec_optional_or_should'."
                        ),
                        evidence=explanation,
                    )
                )
            # Rule 4: Specifically flag OTLP Span.flags bits 0-7 if cited as MUST violation
            # because trace.proto marks Span.flags as `[Optional]` and only bits 10-31 have MUST.
            if (
                repo == "opentelemetry-proto"
                and rel_path.endswith("trace/v1/trace.proto")
                and "flags" in explanation.lower()
                and "bits 10-31" not in explanation.lower()
            ):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="VIOLATION_CITES_OPTIONAL_PROTO_FIELD",
                        target=target,
                        message=(
                            "opentelemetry/proto/trace/v1/trace.proto explicitly marks "
                            "`Span.flags` as `[Optional]` (only bits 10-31 zeroing has MUST); "
                            "reclassify as 'spec_optional_or_should' unless citing a MUST clause."
                        ),
                        evidence=explanation,
                    )
                )

        elif classification == "spec_optional_or_should":
            uncond_must = [c for c in must_clauses if not c.is_conditional]
            # If the section has ONLY unconditional MUST clauses and ZERO SHOULD/MAY clauses,
            # flag unless the explanation explicitly justifies an untriggered conditional or
            # unspecified edge case.
            if (
                section is not None
                and uncond_must
                and not should_clauses
                and not may_clauses
                and not _EXPLANATION_CITES_SHOULD_OR_MAY_RE.search(explanation)
            ):
                findings.append(
                    AuditFinding(
                        severity="WARNING",
                        code="OPTIONAL_CITES_UNCONDITIONAL_MUST",
                        target=target,
                        message=(
                            f"Classified as 'spec_optional_or_should', but cited section "
                            f"'{rel_path}#{anchor}' contains {len(uncond_must)} unconditional MUST "
                            f"clause(s) and 0 SHOULD/MAY clauses."
                        ),
                        evidence=uncond_must[0].text,
                    )
                )
            # Explicitly check F1_always_on: metrics/sdk.md#exemplarfilter states
            # "An OpenTelemetry SDK MUST support the following filters: AlwaysOn, AlwaysOff, TraceBased".
            # Only flag if the explanation does NOT document that the baseline is using default
            # (SHOULD-by-default) configuration rather than failing an explicit AlwaysOn config.
            if (
                rel_path == "specification/metrics/sdk.md"
                and anchor == "exemplarfilter"
                and any(str(s).lower() == "f1_always_on" for s in q.get("scenarios", []))
                and "exemplar_filter: always_on" in explanation.lower()
                and not _EXPLANATION_CITES_SHOULD_OR_MAY_RE.search(explanation)
            ):
                findings.append(
                    AuditFinding(
                        severity="WARNING",
                        code="OPTIONAL_MAY_BE_EXEMPLAR_MUST",
                        target=target,
                        message=(
                            "metrics/sdk.md:1292 states 'An OpenTelemetry SDK MUST support "
                            "the following filters: AlwaysOn, AlwaysOff, TraceBased'. Verify "
                            "whether the baseline SDK fails a MUST requirement when AlwaysOn is "
                            "explicitly configured (versus default TraceBased, which is SHOULD)."
                        ),
                        evidence=explanation,
                    )
                )

    return findings


def _extract_assert_norm_calls(source: str) -> list[tuple[int, str, str]]:
    """Extract ``(line_number, scenario_id, call_body)`` for every ``assert_norm(...)`` in diff.rs."""
    lines = source.splitlines()
    results: list[tuple[int, str, str]] = []
    current_scenario = "<unknown>"
    scenario_arm_re = re.compile(r'^\s*"([A-H]\d(?:_[a-z0-9_]+)?)"')

    i = 0
    while i < len(lines):
        m_arm = scenario_arm_re.match(lines[i])
        if m_arm:
            current_scenario = m_arm.group(1)
        if "assert_norm(" in lines[i] and "fn assert_norm(" not in lines[i]:
            start_ln = i + 1
            depth = 0
            buf: list[str] = []
            j = i
            started = False
            while j < len(lines):
                chunk = lines[j]
                buf.append(chunk)
                for ch in chunk:
                    if ch == "(":
                        depth += 1
                        started = True
                    elif ch == ")":
                        depth -= 1
                if started and depth <= 0:
                    break
                j += 1
            results.append((start_ln, current_scenario, "\n".join(buf)))
            i = j + 1
            continue
        i += 1
    return results


def audit_diff_rs(diff_rs_path: pathlib.Path) -> list[AuditFinding]:
    """Audit normative assertions in ``rust/crates/otlp-mmap-equivalence/src/diff.rs``."""
    findings: list[AuditFinding] = []
    if not diff_rs_path.is_file():
        return findings

    content = diff_rs_path.read_text(encoding="utf-8")
    for line_no, scenario, body in _extract_assert_norm_calls(content):
        # Extract string literals inside the assert_norm call.
        literals = re.findall(r'"((?:[^"\\]|\\.)*)"', body)
        joined = " ".join(literals)
        for rule_name, pattern, rationale in NON_MUST_ASSERTION_PATTERNS:
            if pattern.search(joined):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code=f"DIFF_ASSERT_NON_MUST_{rule_name.upper()}",
                        target=f"{diff_rs_path.name}:{line_no} ({scenario})",
                        message=f"Normative assertion claims MUST for non-MUST OTel spec rule ({rule_name}): {rationale}",
                        evidence=joined[:240],
                    )
                )
    return findings


def audit_compliance_docs(
    audit_doc_path: pathlib.Path, conformance_doc_path: pathlib.Path
) -> list[AuditFinding]:
    """Scan compliance documentation for MUST vs SHOULD/MAY conflation."""
    findings: list[AuditFinding] = []

    if audit_doc_path.is_file():
        lines = audit_doc_path.read_text(encoding="utf-8").splitlines()
        for idx, line in enumerate(lines, 1):
            # Detect verdict legends or compliance criteria that conflate MUST and SHOULD.
            if re.search(r"(?i)compliant.*MUST/SHOULD|normative.*MUST/SHOULD", line):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="DOC_CONFLATES_MUST_AND_SHOULD",
                        target=f"{audit_doc_path.name}:{idx}",
                        message=(
                            "Compliance verdict/legend conflates MUST and SHOULD requirements; "
                            "only MUST/MUST NOT requirements govern spec compliance."
                        ),
                        evidence=line.strip(),
                    )
                )
            # Detect marking OTLP/HTTP absence as Non-Compliant when OTLP/gRPC is supported.
            if re.search(r"(?i)otlp_http.*Non-Compliant|OTLP/HTTP.*Non-Compliant", line):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="DOC_CLAIMS_SHOULD_AS_NON_COMPLIANT",
                        target=f"{audit_doc_path.name}:{idx}",
                        message=(
                            "protocol/exporter.md:181 states SDKs 'SHOULD support both grpc and "
                            "http/protobuf transports and MUST support at least one of them'. "
                            "Supporting OTLP/gRPC satisfies MUST; omitting OTLP/HTTP is an "
                            "optional SHOULD behavioral difference, NOT Non-Compliant."
                        ),
                        evidence=line.strip()[:220],
                    )
                )
            # Detect claiming negative histogram sum omission is MUST NOT.
            if re.search(r"(?i)MUST NOT populate `?sum`? if negative", line):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="DOC_CLAIMS_SHOULD_AS_MUST",
                        target=f"{audit_doc_path.name}:{idx}",
                        message=(
                            "metrics/sdk.md#histogram-aggregations states histogram sum "
                            "'SHOULD NOT be collected' for negative measurements (SHOULD NOT, not MUST NOT)."
                        ),
                        evidence=line.strip()[:220],
                    )
                )
            # Detect claiming RetryInfo or PartialSuccess logging is a Non-Compliant MUST failure.
            if re.search(r"(?i)E-03.*PartialSuccess.*\|\s*\*\*Partial\*\*", line):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="DOC_CLAIMS_SHOULD_AS_COMPLIANCE_GAP",
                        target=f"{audit_doc_path.name}:{idx}",
                        message=(
                            "PartialSuccess logging is a SHOULD (only non-retry on PartialSuccess "
                            "is MUST); do not mark PartialSuccess logging as a MUST compliance gap."
                        ),
                        evidence=line.strip()[:220],
                    )
                )

    if conformance_doc_path.is_file():
        lines = conformance_doc_path.read_text(encoding="utf-8").splitlines()
        for idx, line in enumerate(lines, 1):
            if re.search(r"(?i)normative.*MUST/SHOULD", line):
                findings.append(
                    AuditFinding(
                        severity="ERROR",
                        code="DOC_CONFLATES_MUST_AND_SHOULD",
                        target=f"{conformance_doc_path.name}:{idx}",
                        message="conformance doc conflates MUST and SHOULD as normative requirements.",
                        evidence=line.strip(),
                    )
                )

    return findings


def dump_clauses_report(
    index: SpecIndex, out_path: pathlib.Path, level_filter: str | None = None
) -> None:
    """Write extracted RFC 2119 clauses to a JSON or Markdown file."""
    clauses = index.clauses
    if level_filter:
        lvl = Rfc2119Level(level_filter.upper())
        clauses = [c for c in clauses if c.level == lvl]

    if out_path.suffix.lower() == ".json":
        payload = {
            "stats": index.summary_stats(),
            "clause_count": len(clauses),
            "clauses": [c.to_dict() for c in clauses],
        }
        out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return

    # Markdown output grouped by repo + file.
    lines: list[str] = ["# OpenTelemetry Specification RFC 2119 Clause Inventory", ""]
    stats = index.summary_stats()
    lines.append("| Repository | Unconditional MUST | Conditional MUST | SHOULD | MAY | Total |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
    for repo, s in sorted(stats.items()):
        lines.append(
            f"| `{repo}` | {s['unconditional_must']} | {s['conditional_must']} | "
            f"{s['should']} | {s['may']} | {s['total']} |"
        )
    lines.append("")

    by_file: dict[tuple[str, str], list[SpecClause]] = {}
    for c in clauses:
        by_file.setdefault((c.repo, c.file), []).append(c)

    for (repo, rel), file_cls in sorted(by_file.items()):
        lines.append(f"## `{repo}/{rel}` ({len(file_cls)} clauses)")
        lines.append("")
        for c in file_cls:
            tag = (
                f"{c.level.value} (conditional)"
                if c.level == Rfc2119Level.MUST and c.is_conditional
                else c.level.value
            )
            anchor_suffix = f"#{c.anchor}" if c.anchor else ""
            lines.append(f"- **L{c.line}** [`{tag}`] (`{anchor_suffix}`): {c.text}")
        lines.append("")

    out_path.write_text("\n".join(lines), encoding="utf-8")


def run_audit(
    spec_dir: pathlib.Path,
    repo_root: pathlib.Path = REPO_ROOT,
    proto_dir: pathlib.Path | None = None,
    semconv_dir: pathlib.Path | None = None,
    config_dir: pathlib.Path | None = None,
) -> tuple[SpecIndex, list[AuditFinding]]:
    """Run all RFC 2119 MUST-only compliance audit checks and return index + findings."""
    index = SpecIndex()
    index.index_repo("opentelemetry-specification", spec_dir, subdirs=("specification",))
    if proto_dir:
        index.index_repo(
            "opentelemetry-proto", proto_dir, subdirs=("opentelemetry", "docs")
        )
    if semconv_dir:
        index.index_repo("semantic-conventions", semconv_dir, subdirs=("docs",))
    if config_dir:
        index.index_repo("opentelemetry-configuration", config_dir)

    findings: list[AuditFinding] = []
    findings.extend(
        audit_conformance_yaml(
            index, repo_root / "tests" / "equivalence" / "conformance.yaml"
        )
    )
    findings.extend(
        audit_diff_rs(
            repo_root / "rust" / "crates" / "otlp-mmap-equivalence" / "src" / "diff.rs"
        )
    )
    findings.extend(
        audit_compliance_docs(
            repo_root / "design" / "OTEL_SDK_COMPLIANCE_AUDIT.md",
            repo_root / "docs" / "sdk-conformance.md",
        )
    )
    return index, findings


def format_findings(
    index: SpecIndex, findings: list[AuditFinding], fmt: str = "text"
) -> str:
    """Format audit summary and findings as text, json, or markdown."""
    stats = index.summary_stats()
    errors = [f for f in findings if f.severity == "ERROR"]
    warnings = [f for f in findings if f.severity == "WARNING"]
    infos = [f for f in findings if f.severity == "INFO"]

    if fmt == "json":
        return (
            json.dumps(
                {
                    "spec_stats": stats,
                    "summary": {
                        "errors": len(errors),
                        "warnings": len(warnings),
                        "infos": len(infos),
                    },
                    "findings": [f.to_dict() for f in findings],
                },
                indent=2,
            )
            + "\n"
        )

    if fmt == "markdown":
        out = ["# OTel Spec MUST-Only Compliance Audit", ""]
        out.append("## Indexed Upstream Specification Clauses")
        out.append("")
        out.append("| Repository | Unconditional MUST | Conditional MUST | SHOULD | MAY | Total |")
        out.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
        for repo, s in sorted(stats.items()):
            out.append(
                f"| `{repo}` | {s['unconditional_must']} | {s['conditional_must']} | "
                f"{s['should']} | {s['may']} | {s['total']} |"
            )
        out.append("")
        out.append(
            f"## Findings ({len(errors)} error(s), {len(warnings)} warning(s), {len(infos)} info)"
        )
        out.append("")
        if not findings:
            out.append("All checked manifests, normative assertions, and compliance docs pass MUST-only validation.")
        else:
            for f in findings:
                out.append(f"- **[{f.severity}] `{f.code}`** (`{f.target}`): {f.message}")
                if f.evidence:
                    out.append(f"  > {f.evidence}")
        return "\n".join(out) + "\n"

    # Plain text
    lines = ["=== OpenTelemetry Specification RFC 2119 Index ==="]
    for repo, s in sorted(stats.items()):
        lines.append(
            f"  {repo}: unconditional_must={s['unconditional_must']} "
            f"conditional_must={s['conditional_must']} should={s['should']} "
            f"may={s['may']} total={s['total']}"
        )
    lines.append(
        f"\n=== Audit Findings: {len(errors)} ERROR, {len(warnings)} WARNING, {len(infos)} INFO ==="
    )
    for f in findings:
        lines.append(f"[{f.severity}] {f.code} ({f.target})")
        lines.append(f"    {f.message}")
        if f.evidence:
            lines.append(f"    Evidence: {f.evidence}")
    if not findings:
        lines.append("  PASS: Zero misclassifications or broken spec references found.")
    return "\n".join(lines) + "\n"


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Audit OTLP-MMAP conformance manifests, normative equivalence assertions, "
            "and compliance docs against the live upstream OpenTelemetry Specification "
            "using strict RFC 2119 MUST-only semantics."
        )
    )
    p.add_argument(
        "--spec-dir",
        type=pathlib.Path,
        required=True,
        help="Path to local checkout of open-telemetry/opentelemetry-specification.",
    )
    p.add_argument(
        "--proto-dir",
        type=pathlib.Path,
        default=None,
        help="Optional path to local checkout of open-telemetry/opentelemetry-proto.",
    )
    p.add_argument(
        "--semconv-dir",
        type=pathlib.Path,
        default=None,
        help="Optional path to local checkout of open-telemetry/semantic-conventions.",
    )
    p.add_argument(
        "--config-dir",
        type=pathlib.Path,
        default=None,
        help="Optional path to local checkout of open-telemetry/opentelemetry-configuration.",
    )
    p.add_argument(
        "--repo-root",
        type=pathlib.Path,
        default=REPO_ROOT,
        help="Path to the otlp-mmap repository root (defaults to parent of scripts/).",
    )
    p.add_argument(
        "--format",
        choices=("text", "json", "markdown"),
        default="text",
        help="Output format (default: text).",
    )
    p.add_argument(
        "--dump-clauses",
        type=pathlib.Path,
        default=None,
        help="Optional file path (.json or .md) to write the extracted RFC 2119 clause inventory.",
    )
    p.add_argument(
        "--filter-level",
        choices=("must", "should", "may"),
        default=None,
        help="Optional RFC 2119 level filter when used with --dump-clauses.",
    )
    p.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero on WARNING findings in addition to ERROR findings.",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    index, findings = run_audit(
        spec_dir=args.spec_dir,
        repo_root=args.repo_root,
        proto_dir=args.proto_dir,
        semconv_dir=args.semconv_dir,
        config_dir=args.config_dir,
    )

    if args.dump_clauses is not None:
        dump_clauses_report(index, args.dump_clauses, level_filter=args.filter_level)

    sys.stdout.write(format_findings(index, findings, fmt=args.format))

    has_error = any(f.severity == "ERROR" for f in findings)
    has_warning = any(f.severity == "WARNING" for f in findings)
    if has_error or (args.strict and has_warning):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
