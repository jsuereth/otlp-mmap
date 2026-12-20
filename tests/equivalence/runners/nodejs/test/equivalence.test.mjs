import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { NodeTracerProvider } from '@opentelemetry/sdk-trace-node';
import { InMemoryMetricExporter, MeterProvider, MetricReader } from '@opentelemetry/sdk-metrics';
import {
  InMemoryLogRecordExporter,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import {
  loadConfigFile,
  matchGlob,
  parseConfig,
  parseResourceAttributes,
  parseSeverity,
} from '../config/config.mjs';
import { runMmap } from '../harness/mmap.mjs';
import {
  buildLoggerConfigurator,
  buildReferenceLoggerProvider,
  buildReferenceMeterProvider,
  buildReferenceResource,
  buildReferenceTracerProvider,
  compileViews,
  normalizeEndpoint,
  selectTemporalityPreference,
} from '../harness/reference.mjs';
import { allScenarios, resolveScenario } from '../scenarios/registry.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const RUNNER_DIR = resolve(__dirname, '..');
const SCENARIOS_DIR = join(RUNNER_DIR, 'scenarios');
const CONFIGS_DIR = resolve(RUNNER_DIR, '..', '..', 'configs');
const RUN_PENDING = process.env.OTLP_MMAP_RUN_PENDING === '1';

class InMemoryManualMetricReader extends MetricReader {
  constructor() {
    super();
  }
  async onForceFlush() {}
  async onShutdown() {}
}

/**
 * Extract all static import/export specifiers and dynamic import()/require() calls from JS source.
 */
function extractModuleSpecifiers(source) {
  // Strip single-line and multi-line comments so comments mentioning otlp-mmap don't false-positive.
  const stripped = source
    .replace(/\/\*[\s\S]*?\*\//g, '')
    .replace(/(^|[^:\\])\/\/[^\n]*/g, '$1');

  const specifiers = [];
  const patterns = [
    /\b(?:import|export)\s+(?:[^'"]*?\s+from\s+)?['"]([^'"]+)['"]/g,
    /\bimport\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
    /\brequire\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
  ];
  for (const re of patterns) {
    let match;
    while ((match = re.exec(stripped)) !== null) {
      specifiers.push(match[1]);
    }
  }
  return specifiers;
}

describe('Architectural Invariant: Zero otlp-mmap Imports in scenarios/', () => {
  it('enforces that every file in scenarios/ imports only standard OTel APIs and local scenario modules', () => {
    const files = readdirSync(SCENARIOS_DIR).filter((f) => f.endsWith('.mjs'));
    assert.ok(files.length > 0, 'expected scenario modules in scenarios/');

    for (const file of files) {
      const fullPath = join(SCENARIOS_DIR, file);
      const src = readFileSync(fullPath, 'utf8');
      const specifiers = extractModuleSpecifiers(src);
      assert.ok(
        specifiers.length > 0 || file === 'constants.mjs',
        `expected imports in ${file}`,
      );

      for (const spec of specifiers) {
        assert.ok(
          !spec.toLowerCase().includes('otlp-mmap') && !spec.toLowerCase().includes('otlp_mmap'),
          `${file} imports forbidden package "${spec}" (scenarios/ must use OTel API only)`,
        );
        const allowed =
          spec === '@opentelemetry/api' ||
          spec === '@opentelemetry/api-logs' ||
          spec.startsWith('./');
        assert.ok(
          allowed,
          `${file} imports unexpected module "${spec}" (only @opentelemetry/api, @opentelemetry/api-logs, and ./ modules allowed)`,
        );
      }
    }
  });
});

describe('Scenario Registry Completeness', () => {
  it('registers all 45 canonical scenario IDs (A1-H2) and resolves aliases', () => {
    const expectedCanonical = [
      'A1',
      'A2',
      'A3_fill_missing',
      'A3_override',
      'A3_sdk_only',
      'A4',
      'A5',
      'B1',
      'B2',
      'B3',
      'B4',
      'B5',
      'B6_shared_sdk',
      'B6_post_sample_off',
      'B6_post_sample_on',
      'B7',
      'C1',
      'C2',
      'C3',
      'C4',
      'C5',
      'C6',
      'C7',
      'C8',
      'D1',
      'D2',
      'D3',
      'E1',
      'E2',
      'E3',
      'E4',
      'E5',
      'F1_trace_based',
      'F1_always_off',
      'F1_always_on',
      'F2',
      'F3',
      'F4',
      'G1',
      'G2',
      'G3',
      'G4',
      'H1_disabled',
      'H1_otap',
      'H2',
    ];

    assert.equal(allScenarios().length, 45);
    for (const id of expectedCanonical) {
      const desc = resolveScenario(id);
      assert.equal(desc.id, id);
      assert.equal(typeof desc.run, 'function');
    }

    // Short aliases
    assert.equal(resolveScenario('A3').id, 'A3_fill_missing');
    assert.equal(resolveScenario('B6').id, 'B6_shared_sdk');
    assert.equal(resolveScenario('F1').id, 'F1_trace_based');
    assert.equal(resolveScenario('H1').id, 'H1_otap');

    // Case-insensitive lookup
    assert.equal(resolveScenario('a3_fill_missing').id, 'A3_fill_missing');
    assert.equal(resolveScenario('h1_otap').id, 'H1_otap');
  });

  it('run-nodejs-runner.sh --list outputs all 45 scenarios', () => {
    const wrapper = join(RUNNER_DIR, 'run-nodejs-runner.sh');
    const out = execFileSync(wrapper, ['--list'], { encoding: 'utf8' });
    const lines = out.trim().split('\n');
    assert.equal(lines.length, 45);
    assert.ok(lines.some((l) => l.startsWith('A1\t[A]\t')));
    assert.ok(lines.some((l) => l.startsWith('H2\t[H]\t')));
  });
});

describe('Declarative Config Parser, Env Substitution & Harness Helpers', () => {
  it('handles single-pass ${VAR:-default}, $$, leading underscore, no double-sub, and type coercion', () => {
    const env = {
      OTLP_EQ_ENV_SVC: 'env-service',
      OTLP_EQ_ENV_INT: '42',
      OTLP_EQ_ENV_BOOL: 'true',
      OTLP_EQ_ENV_DOUBLE: '3.25',
      OTLP_EQ_NO_DOUBLE_SUB: '${OTLP_EQ_ENV_SVC}',
      _OTLP_EQ_LEADING_UNDERSCORE: 'underscore-ok',
    };
    const raw = `
file_format: "1.0"
resource:
  attributes_list: "deployment.environment.name=from_list,cloud.region=us%20east%2C1,team.owner=observability"
  attributes:
    - name: deployment.environment.name
      value: staging
    - name: env.svc
      value: \${OTLP_EQ_ENV_SVC}
    - name: env.fallback
      value: \${OTLP_EQ_UNSET:-fallback-val}
    - name: env.unset
      value: \${OTLP_EQ_UNSET}
    - name: env.escaped
      value: "$$LITERAL"
    - name: env.leading_underscore
      value: \${_OTLP_EQ_LEADING_UNDERSCORE}
    - name: env.no_double_sub
      value: \${OTLP_EQ_NO_DOUBLE_SUB}
    - name: env.int
      value: \${OTLP_EQ_ENV_INT}
    - name: env.bool
      value: \${OTLP_EQ_ENV_BOOL}
    - name: env.double
      value: \${OTLP_EQ_ENV_DOUBLE}
    - name: env.str_coerced
      type: string
      value: \${OTLP_EQ_ENV_INT}
`;
    const doc = parseConfig(raw, (k) => env[k]);
    const attrs = parseResourceAttributes(doc.resource);

    assert.equal(attrs['deployment.environment.name'], 'staging');
    assert.equal(attrs['cloud.region'], 'us east,1');
    assert.equal(attrs['team.owner'], 'observability');
    assert.equal(attrs['env.svc'], 'env-service');
    assert.equal(attrs['env.fallback'], 'fallback-val');
    assert.equal('env.unset' in attrs, false);
    assert.equal(attrs['env.escaped'], '$LITERAL');
    assert.equal(attrs['env.leading_underscore'], 'underscore-ok');
    assert.equal(attrs['env.no_double_sub'], '${OTLP_EQ_ENV_SVC}');
    assert.strictEqual(attrs['env.int'], 42);
    assert.strictEqual(attrs['env.bool'], true);
    assert.strictEqual(attrs['env.double'], 3.25);
    assert.strictEqual(attrs['env.str_coerced'], '42');
  });

  it('evaluates OTel globs (* and ?), severities, and endpoint normalization', () => {
    assert.equal(matchGlob('http.server.*', 'HTTP.Server.Duration', true), true);
    assert.equal(matchGlob('http.server.*', 'HTTP.Server.Duration', false), false);
    assert.equal(matchGlob('db.?.time', 'db.q.time', false), true);
    assert.equal(matchGlob('db.?.time', 'db.query.time', false), false);

    assert.equal(parseSeverity('info'), SeverityNumber.INFO);
    assert.equal(parseSeverity('DEBUG'), SeverityNumber.DEBUG);
    assert.equal(parseSeverity(17), SeverityNumber.ERROR);
    assert.equal(parseSeverity('0'), SeverityNumber.UNSPECIFIED);

    assert.equal(normalizeEndpoint('127.0.0.1:4317/'), 'http://127.0.0.1:4317');
    assert.equal(normalizeEndpoint('http://127.0.0.1:4317/'), 'http://127.0.0.1:4317');
    assert.equal(normalizeEndpoint('https://localhost:4317'), 'https://localhost:4317');
  });

  it('parses every shared equivalence YAML config cleanly', () => {
    const yamlFiles = readdirSync(CONFIGS_DIR).filter((f) => f.endsWith('.yaml'));
    assert.ok(yamlFiles.length >= 25, `expected shared YAML configs in ${CONFIGS_DIR}`);

    for (const f of yamlFiles) {
      const doc = loadConfigFile(join(CONFIGS_DIR, f), () => undefined);
      assert.equal(doc.file_format, '1.0', `unexpected file_format in ${f}`);
      // Verify helper compilers never throw on any shared config
      buildReferenceResource('A1', doc);
      selectTemporalityPreference(doc);
      compileViews(doc?.meter_provider?.views);
      buildLoggerConfigurator(
        doc?.logger_provider?.['logger_configurator/development'] ??
          doc?.logger_provider?.logger_configurator,
      );
    }
  });

  it('enforces resource_merge_mode (fill_missing, override, sdk_only)', () => {
    const fillDoc = loadConfigFile(join(CONFIGS_DIR, 'A3_fill_missing.yaml'));
    const fillRes = buildReferenceResource('A3_fill_missing', fillDoc);
    assert.equal(fillRes.attributes['service.name'], 'conformance-svc');
    assert.equal(fillRes.attributes['sdk.only.attr'], 'from-sdk');
    assert.equal(fillRes.attributes['deployment.environment.name'], 'staging');
    assert.equal(fillRes.attributes['cloud.region'], 'us east,1');

    const overDoc = loadConfigFile(join(CONFIGS_DIR, 'A3_override.yaml'));
    const overRes = buildReferenceResource('A3_override', overDoc);
    assert.equal(overRes.attributes['service.name'], 'yaml-svc');
    assert.equal(overRes.attributes['sdk.only.attr'], 'from-sdk');

    const sdkOnlyDoc = loadConfigFile(join(CONFIGS_DIR, 'A3_sdk_only.yaml'));
    const sdkOnlyRes = buildReferenceResource('A3_sdk_only', sdkOnlyDoc);
    assert.equal(sdkOnlyRes.attributes['service.name'], 'conformance-svc');
    assert.equal(sdkOnlyRes.attributes['deployment.environment.name'], undefined);
  });

  it('wires declarative YAML configs cleanly into Reference SDK providers (B5, E1, E3, G3, G4)', async () => {
    const runWithCfg = async (id, cfgFile) => {
      const desc = resolveScenario(id);
      const doc = loadConfigFile(join(CONFIGS_DIR, cfgFile));
      const res = buildReferenceResource(id, doc);
      const spanExp = new InMemorySpanExporter();
      const metricExp = new InMemoryMetricExporter(1);
      const logExp = new InMemoryLogRecordExporter();
      const tp = buildReferenceTracerProvider(res, doc, spanExp);
      const mp = buildReferenceMeterProvider(res, doc, metricExp, true);
      const lp = buildReferenceLoggerProvider(res, doc, logExp);
      await desc.run(tp, mp, lp, async () => {
        await mp.forceFlush();
      });
      await Promise.all([tp.forceFlush(), mp.forceFlush(), lp.forceFlush()]);
      const spans = [...spanExp.getFinishedSpans()];
      const metrics = [...metricExp.getMetrics()];
      const logs = [...logExp.getFinishedLogRecords()];
      await Promise.all([tp.shutdown(), mp.shutdown(), lp.shutdown()]);
      return { spans, metrics, logs };
    };

    const b5 = await runWithCfg('B5', 'B5_span_limits.yaml');
    assert.equal(b5.spans.length, 1);
    assert.equal(b5.spans[0].attributes['a1.long'], '01234567');
    assert.deepEqual(b5.spans[0].attributes['a2.arr'], ['abcdefgh', 'short']);
    assert.equal(b5.spans[0].droppedAttributesCount, 3);
    assert.equal(b5.spans[0].events.length, 2);
    assert.equal(b5.spans[0].droppedEventsCount, 2);
    assert.equal(b5.spans[0].links.length, 2);
    assert.equal(b5.spans[0].droppedLinksCount, 2);

    const e1 = await runWithCfg('E1', 'E1_views_selectors.yaml');
    const e1Names = e1.metrics
      .flatMap((rm) => rm.scopeMetrics.flatMap((sm) => sm.metrics.map((m) => m.descriptor.name)))
      .sort();
    assert.deepEqual(e1Names, [
      'db.query.time_ms',
      'e1.meter.matched',
      'e1.unmatched.counter',
      'http.server.renamed',
    ]);

    const e3 = await runWithCfg('E3', 'E3_views_attr_keys.yaml');
    const e3Pts = e3.metrics.flatMap((rm) =>
      rm.scopeMetrics.flatMap((sm) => sm.metrics.flatMap((m) => m.dataPoints)),
    );
    assert.equal(e3Pts.length, 1);
    assert.equal(e3Pts[0].value, 6);
    assert.deepEqual(e3Pts[0].attributes, { 'http.method': 'GET', 'http.status_code': 200 });

    const g3 = await runWithCfg('G3', 'G3_logger_configurator.yaml');
    assert.deepEqual(
      g3.logs.map((r) => r.eventName),
      [
        'g3.default.info',
        'g3.default.warn',
        'g3.default.unspec',
        'g3.audit.debug',
        'g3.audit.info',
        'g3.audit.unspec',
        'g3.sampled.with_sampled_span',
        'g3.sampled.no_span',
      ],
    );

    const g4 = await runWithCfg('G4', 'G4_log_limits.yaml');
    assert.equal(g4.logs.length, 1);
    assert.equal(g4.logs[0].body.length, 200);
    assert.equal(g4.logs[0].attributes.k1, '11111111');
    assert.equal(g4.logs[0].attributes.k2, '22222222');
    assert.equal(g4.logs[0].droppedAttributesCount, 3);
  });
});

describe('All Scenarios Reference SDK Self-Check', () => {
  for (const desc of allScenarios()) {
    const skipOpt = desc.pendingReason && !RUN_PENDING ? { skip: desc.pendingReason } : {};
    it(`Reference SDK: ${desc.id} - ${desc.title}`, skipOpt, async () => {
      const res = buildReferenceResource(desc.id, null);

      const spanExporter = new InMemorySpanExporter();
      const tp = new NodeTracerProvider({
        resource: res,
        spanProcessors: [new SimpleSpanProcessor(spanExporter)],
      });

      const reader = new InMemoryManualMetricReader();
      const mp = new MeterProvider({
        resource: res,
        readers: [reader],
      });

      const logExporter = new InMemoryLogRecordExporter();
      const lp = new LoggerProvider({
        resource: res,
        processors: [new SimpleLogRecordProcessor({ exporter: logExporter })],
      });

      const flush = async () => {
        await reader.collect();
      };

      await desc.run(tp, mp, lp, flush);
      await reader.collect();
      await Promise.all([tp.shutdown(), mp.shutdown(), lp.shutdown()]);
    });
  }
});

describe('All Scenarios OTLP-MMAP Node.js SDK Self-Check', () => {
  for (const desc of allScenarios()) {
    const skipOpt = desc.pendingReason && !RUN_PENDING ? { skip: desc.pendingReason } : {};
    it(`OTLP-MMAP SDK: ${desc.id} - ${desc.title}`, skipOpt, async () => {
      const tmpDir = mkdtempSync(join(tmpdir(), `otlp-mmap-eq-${desc.id}-`));
      try {
        const mmapFile = join(tmpDir, `${desc.id}.otlp`);
        await runMmap(desc, {
          mmapFile,
          mmapDir: tmpDir,
          flushSleepMs: 1, // fast self-check without external collector
        });

        if (desc.id === 'H2') {
          for (const name of ['audit-app.otlp', 'app.otlp']) {
            const st = statSync(join(tmpDir, name));
            assert.ok(st.size > 0, `H2 file ${name} should be non-empty`);
          }
          return;
        }

        const st = statSync(mmapFile);
        assert.ok(st.size > 0, `mmap file ${mmapFile} should be non-empty`);
      } finally {
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  }
});
