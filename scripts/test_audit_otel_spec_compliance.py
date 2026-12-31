#!/usr/bin/env python3
"""Unit tests for scripts/audit_otel_spec_compliance.py."""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import textwrap
import unittest

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import audit_otel_spec_compliance as auditor  # noqa: E402


class TestGithubSlug(unittest.TestCase):
    def test_slug_strips_links_code_and_handles_duplicates(self) -> None:
        seen: dict[str, int] = {}
        self.assertEqual(
            auditor.github_slug("`Exemplar` [Defaults](foo.md)", seen),
            "exemplar-defaults",
        )
        self.assertEqual(
            auditor.github_slug("ForceFlush", seen),
            "forceflush",
        )
        self.assertEqual(
            auditor.github_slug("ForceFlush", seen),
            "forceflush-1",
        )
        self.assertEqual(
            auditor.github_slug("Base2 Exponential Bucket Histogram", seen),
            "base2-exponential-bucket-histogram",
        )


class TestMarkdownClauseParsing(unittest.TestCase):
    def test_distinguishes_unconditional_conditional_should_may_and_ignores_code(self) -> None:
        md = textwrap.dedent(
            """\
            # Sample Spec

            ## Attribute Limits

            By default an SDK SHOULD apply truncation.

            If an SDK provides a way to:

            - set an attribute value length limit:
              - if it is a string, SDKs MUST truncate that value.
              - otherwise a value MUST NOT be truncated.

            ```rust
            // Code comments with MUST MUST NOT SHOULD MAY must be ignored!
            ```

            <!-- HTML comments with MUST MUST NOT are also ignored -->

            ## Exporter

            The SDK MUST support at least one transport.
            Implementations MAY support JSON.
            """
        )
        secs, clauses = auditor.parse_markdown_file(
            "opentelemetry-specification", "specification/sample.md", md
        )
        self.assertIn("attribute-limits", secs)
        self.assertIn("exporter", secs)

        # Code block and HTML comment clauses must be excluded.
        self.assertFalse(any("Code comments" in c.text for c in clauses))
        self.assertFalse(any("HTML comments" in c.text for c in clauses))

        # Check levels & conditional propagation from parent bullet.
        attr_clauses = secs["attribute-limits"].clauses
        self.assertEqual(len(attr_clauses), 3)
        self.assertEqual(attr_clauses[0].level, auditor.Rfc2119Level.SHOULD)
        self.assertEqual(attr_clauses[1].level, auditor.Rfc2119Level.MUST)
        self.assertTrue(attr_clauses[1].is_conditional)
        self.assertEqual(attr_clauses[2].level, auditor.Rfc2119Level.MUST)
        self.assertTrue(attr_clauses[2].is_conditional)

        exp_clauses = secs["exporter"].clauses
        self.assertEqual(len(exp_clauses), 2)
        self.assertEqual(exp_clauses[0].level, auditor.Rfc2119Level.MUST)
        self.assertFalse(exp_clauses[0].is_conditional)
        self.assertEqual(exp_clauses[1].level, auditor.Rfc2119Level.MAY)

    def test_parent_anchor_links_subsections(self) -> None:
        md = textwrap.dedent(
            """\
            ## Aggregation

            The SDK MUST provide Sum Aggregation.

            ### Sum Aggregation

            | Instrument | SumType |
            | --- | --- |
            | Histogram | Monotonic |
            """
        )
        secs, _ = auditor.parse_markdown_file(
            "opentelemetry-specification", "specification/metrics/sdk.md", md
        )
        self.assertEqual(secs["sum-aggregation"].parent_anchor, "aggregation")
        self.assertEqual(len(secs["aggregation"].must_clauses), 1)
        self.assertEqual(len(secs["sum-aggregation"].clauses), 0)


class TestConformanceYamlAudit(unittest.TestCase):
    def _build_fixture(self, tmp: pathlib.Path) -> tuple[auditor.SpecIndex, pathlib.Path]:
        spec_root = tmp / "spec"
        (spec_root / "specification" / "trace").mkdir(parents=True)
        (spec_root / "specification" / "metrics").mkdir(parents=True)
        (spec_root / "specification" / "trace" / "sdk.md").write_text(
            textwrap.dedent(
                """\
                # Trace SDK

                ## Random trace flag

                For root span contexts, the SDK SHOULD set the Random flag.

                ## Strict Section

                The SDK MUST randomly generate TraceId and SpanId.
                """
            ),
            encoding="utf-8",
        )
        (spec_root / "specification" / "metrics" / "sdk.md").write_text(
            textwrap.dedent(
                """\
                # Metrics SDK

                ## Instrument selection criteria

                The SDK MAY support wildcard pattern matching for the name criterion.

                ## Aggregation

                The SDK MUST provide Sum Aggregation.

                ### Sum Aggregation

                | Instrument | SumType |
                | --- | --- |
                | Histogram | Monotonic |
                """
            ),
            encoding="utf-8",
        )

        proto_root = tmp / "proto"
        (proto_root / "opentelemetry" / "proto" / "trace" / "v1").mkdir(parents=True)
        (proto_root / "opentelemetry" / "proto" / "trace" / "v1" / "trace.proto").write_text(
            textwrap.dedent(
                """\
                message Span {
                  // High 22 bits MUST be set to zero.
                  // [Optional].
                  fixed32 flags = 16;
                }
                """
            ),
            encoding="utf-8",
        )

        idx = auditor.SpecIndex()
        idx.index_repo("opentelemetry-specification", spec_root, subdirs=("specification",))
        idx.index_repo("opentelemetry-proto", proto_root, subdirs=("opentelemetry",))
        return idx, tmp / "conformance.yaml"

    def test_flags_mislabeled_should_may_and_broken_anchors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            idx, conf_path = self._build_fixture(pathlib.Path(td))
            conf_path.write_text(
                textwrap.dedent(
                    """\
                    schema_version: 1
                    pending: []
                    quirks:
                      - id: bad-should-as-violation
                        language: go
                        classification: upstream_sdk_spec_violation
                        scenarios: ["*"]
                        spec_reference: "Random flag"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/trace/sdk.md#random-trace-flag"
                        explanation: "SDK SHOULD set Random flag."
                      - id: bad-wildcard-as-violation
                        language: java
                        classification: upstream_sdk_spec_violation
                        scenarios: ["E1"]
                        spec_reference: "Wildcard"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#instrument-selection-criteria"
                        explanation: "SDK MAY support wildcard matching."
                      - id: bad-proto-optional-flags
                        language: python
                        classification: upstream_sdk_spec_violation
                        scenarios: ["*"]
                        spec_reference: "Span.flags"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-proto/blob/main/opentelemetry/proto/trace/v1/trace.proto"
                        explanation: "Python omits Span.flags SAMPLED bit."
                      - id: broken-anchor
                        language: rust
                        classification: spec_optional_or_should
                        scenarios: ["A1"]
                        spec_reference: "Missing"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/trace/sdk.md#does-not-exist"
                        explanation: "Missing section."
                      - id: optional-on-unconditional-must
                        language: rust
                        classification: spec_optional_or_should
                        scenarios: ["B1"]
                        spec_reference: "Strict"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/trace/sdk.md#strict-section"
                        explanation: "Baseline returns all-zero TraceId."
                      - id: valid-parent-must-table
                        language: python
                        classification: upstream_sdk_spec_violation
                        scenarios: ["E4"]
                        spec_reference: "Sum Aggregation"
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#sum-aggregation"
                        explanation: "SDK MUST provide Sum Aggregation with Histogram -> Monotonic."
                    """
                ),
                encoding="utf-8",
            )
            findings = auditor.audit_conformance_yaml(idx, conf_path)
            codes_by_target = {(f.target, f.code) for f in findings}

            self.assertIn(
                ("conformance.yaml#bad-should-as-violation", "VIOLATION_CITES_NON_MUST_SECTION"),
                codes_by_target,
            )
            self.assertIn(
                ("conformance.yaml#bad-wildcard-as-violation", "VIOLATION_CITES_OPTIONAL_WILDCARD"),
                codes_by_target,
            )
            self.assertIn(
                ("conformance.yaml#bad-proto-optional-flags", "VIOLATION_CITES_OPTIONAL_PROTO_FIELD"),
                codes_by_target,
            )
            self.assertIn(
                ("conformance.yaml#broken-anchor", "BROKEN_SPEC_ANCHOR"),
                codes_by_target,
            )
            self.assertIn(
                ("conformance.yaml#optional-on-unconditional-must", "OPTIONAL_CITES_UNCONDITIONAL_MUST"),
                codes_by_target,
            )
            # Parent-MUST normative subsection table passes cleanly.
            self.assertFalse(
                any(f.target == "conformance.yaml#valid-parent-must-table" for f in findings)
            )


class TestDiffRsAndDocsAudit(unittest.TestCase):
    def test_flags_non_must_claims_in_diff_rs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            diff_rs = pathlib.Path(td) / "diff.rs"
            diff_rs.write_text(
                textwrap.dedent(
                    """\
                    match scenario.id {
                        "C4" => {
                            assert_norm(
                                diffs,
                                ok,
                                "normative.C4.sum",
                                "None",
                                "Some(1.0)",
                                "histogram sum MUST be omitted when negative values are recorded",
                            );
                        }
                        "C1" => {
                            assert_norm(
                                diffs,
                                ok,
                                "normative.C1.finite",
                                "finite",
                                "NaN",
                                "otlp-mmap-collector discards NaN measurements (metrics/sdk.md#numerical-limits-handling permits implementation-defined handling; MUST NOT throw)",
                            );
                        }
                        _ => {}
                    }
                    """
                ),
                encoding="utf-8",
            )
            findings = auditor.audit_diff_rs(diff_rs)
            self.assertEqual(len(findings), 1)
            self.assertEqual(findings[0].code, "DIFF_ASSERT_NON_MUST_NEGATIVE_HISTOGRAM_SUM")

    def test_flags_must_should_conflation_in_docs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = pathlib.Path(td)
            audit_md = p / "OTEL_SDK_COMPLIANCE_AUDIT.md"
            conf_md = p / "sdk-conformance.md"
            audit_md.write_text(
                textwrap.dedent(
                    """\
                    - **Compliant**: Matches normative OpenTelemetry MUST/SHOULD requirements.
                    | **E-06** | **OTLP/HTTP** | ... | **Non-Compliant** |
                    """
                ),
                encoding="utf-8",
            )
            conf_md.write_text("# Conformance\nOnly MUST governs compliance.\n", encoding="utf-8")
            findings = auditor.audit_compliance_docs(audit_md, conf_md)
            codes = {f.code for f in findings}
            self.assertIn("DOC_CONFLATES_MUST_AND_SHOULD", codes)
            self.assertIn("DOC_CLAIMS_SHOULD_AS_NON_COMPLIANT", codes)

    def test_dump_clauses_json_and_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = pathlib.Path(td)
            spec_root = p / "spec"
            (spec_root / "specification").mkdir(parents=True)
            (spec_root / "specification" / "a.md").write_text(
                "# A\n\nThe SDK MUST work.\nThe SDK SHOULD log.\n", encoding="utf-8"
            )
            idx = auditor.SpecIndex()
            idx.index_repo("opentelemetry-specification", spec_root, subdirs=("specification",))

            json_out = p / "out.json"
            md_out = p / "out.md"
            auditor.dump_clauses_report(idx, json_out, level_filter="must")
            auditor.dump_clauses_report(idx, md_out)

            payload = json.loads(json_out.read_text(encoding="utf-8"))
            self.assertEqual(payload["clause_count"], 1)
            self.assertEqual(payload["clauses"][0]["level"], "MUST")
            self.assertIn("The SDK MUST work.", md_out.read_text(encoding="utf-8"))
            self.assertIn("The SDK SHOULD log.", md_out.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
