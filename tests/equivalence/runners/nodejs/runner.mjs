#!/usr/bin/env node
/**
 * OpenTelemetry SDK Equivalence Test Specification Runner for Node.js.
 *
 * Executes all 45 canonical scenarios (A1-H2) in either:
 *   --mode reference : Official @opentelemetry/sdk-* exporting OTLP/gRPC to --endpoint
 *   --mode mmap      : @jsuereth/otlp-mmap writing to --mmap-file (or --mmap-dir for H2)
 */
import { parseArgs } from 'node:util';
import { allScenarios, resolveScenario } from './scenarios/registry.mjs';

function parseCliArgs(argv) {
  const { values } = parseArgs({
    args: argv,
    strict: true,
    allowPositionals: false,
    options: {
      mode: { type: 'string', default: '' },
      scenario: { type: 'string', default: '' },
      endpoint: { type: 'string', default: '' },
      'mmap-file': { type: 'string', default: '' },
      'mmap-dir': { type: 'string', default: '' },
      config: { type: 'string', default: '' },
      list: { type: 'boolean', default: false },
    },
  });
  return values;
}

async function main() {
  let args;
  try {
    args = parseCliArgs(process.argv.slice(2));
  } catch (err) {
    console.error(`error: ${err.message}`);
    process.exit(2);
  }

  if (args.list) {
    for (const d of allScenarios()) {
      process.stdout.write(`${d.id}\t[${d.suite}]\t${d.title}\n`);
    }
    return;
  }

  if (!args.scenario) {
    console.error('error: --scenario is required (use --list to inspect available scenarios)');
    process.exit(2);
  }

  let desc;
  try {
    desc = resolveScenario(args.scenario);
  } catch (err) {
    console.error(`error: ${err.message}`);
    process.exit(2);
  }

  const mode = args.mode.trim().toLowerCase();
  const opts = {
    mode,
    scenarioId: desc.id,
    endpoint: args.endpoint,
    mmapFile: args['mmap-file'],
    mmapDir: args['mmap-dir'],
    configPath: args.config,
  };

  try {
    if (mode === 'reference') {
      const { runReference } = await import('./harness/reference.mjs');
      await runReference(desc, opts);
    } else if (mode === 'mmap') {
      const { runMmap } = await import('./harness/mmap.mjs');
      await runMmap(desc, opts);
    } else {
      console.error(`error: invalid --mode "${args.mode}" (expected 'reference' or 'mmap')`);
      process.exit(2);
    }
  } catch (err) {
    console.error(`scenario ${desc.id} (${mode}) failed: ${err?.stack || err}`);
    process.exit(1);
  }
}

await main();
