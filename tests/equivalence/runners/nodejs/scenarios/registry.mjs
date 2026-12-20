/**
 * Scenario registry for all 45 canonical OpenTelemetry SDK Equivalence Test Specification
 * workloads (A1–H2).
 *
 * ARCHITECTURAL INVARIANT: Nothing inside scenarios/ may ever import any otlp-mmap package.
 * Every scenario function depends strictly on @opentelemetry/api and @opentelemetry/api-logs.
 */
import { suiteAScenarios } from './suite_a.mjs';
import { suiteBScenarios } from './suite_b.mjs';
import { suiteCScenarios } from './suite_c.mjs';
import { suiteDScenarios } from './suite_d.mjs';
import { suiteEScenarios } from './suite_e.mjs';
import { suiteFScenarios } from './suite_f.mjs';
import { suiteGScenarios } from './suite_g.mjs';
import { suiteHScenarios } from './suite_h.mjs';

export { DEFAULT_SCHEMA_URL } from './constants.mjs';

/**
 * @typedef {() => Promise<void>} FlushFunc
 * @typedef {(
 *   tracerProvider: import('@opentelemetry/api').TracerProvider,
 *   meterProvider: import('@opentelemetry/api').MeterProvider,
 *   loggerProvider: import('@opentelemetry/api-logs').LoggerProvider,
 *   flush: FlushFunc,
 * ) => Promise<void> | void} ScenarioFunc
 * @typedef {{
 *   id: string,
 *   suite: string,
 *   title: string,
 *   multiCycle?: boolean,
 *   pendingReason?: string,
 *   run: ScenarioFunc,
 * }} ScenarioDescriptor
 */

/** @type {Map<string, ScenarioDescriptor>} */
const registry = new Map();

const ALIASES = new Map([
  ['A3', 'A3_fill_missing'],
  ['B6', 'B6_shared_sdk'],
  ['F1', 'F1_trace_based'],
  ['H1', 'H1_otap'],
]);

for (const descriptor of [
  ...suiteAScenarios,
  ...suiteBScenarios,
  ...suiteCScenarios,
  ...suiteDScenarios,
  ...suiteEScenarios,
  ...suiteFScenarios,
  ...suiteGScenarios,
  ...suiteHScenarios,
]) {
  if (registry.has(descriptor.id)) {
    throw new Error(`duplicate scenario ID: ${descriptor.id}`);
  }
  registry.set(descriptor.id, {
    multiCycle: false,
    pendingReason: '',
    ...descriptor,
  });
}

/**
 * Resolve a scenario ID (including short aliases A3, B6, F1, H1 and case-insensitive matches).
 * @param {string} rawId
 * @returns {ScenarioDescriptor}
 */
export function resolveScenario(rawId) {
  const trimmed = String(rawId ?? '').trim();
  const aliasTarget = ALIASES.get(trimmed) ?? ALIASES.get(trimmed.toUpperCase());
  const lookup = aliasTarget ?? trimmed;

  const exact = registry.get(lookup);
  if (exact) return exact;

  const lower = lookup.toLowerCase();
  for (const [id, desc] of registry.entries()) {
    if (id.toLowerCase() === lower) {
      return desc;
    }
  }
  throw new Error(`unknown scenario "${rawId}" (available: ${listScenarioIds().join(', ')})`);
}

/**
 * Return all registered scenario descriptors sorted lexicographically by ID.
 * @returns {ScenarioDescriptor[]}
 */
export function allScenarios() {
  return listScenarioIds().map((id) => registry.get(id));
}

/**
 * Return all canonical scenario IDs sorted lexicographically.
 * @returns {string[]}
 */
export function listScenarioIds() {
  return Array.from(registry.keys()).sort();
}
