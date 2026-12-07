#!/usr/bin/env node
/**
 * Portable zero-network C++20 N-API native addon compiler.
 * Works identically on Debian/Ubuntu hosts, macOS, and node:24-alpine Docker images
 * without requiring node-gyp to download Node headers over the network.
 */
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const pkgRoot = resolve(__dirname, '..');
const nativeDir = join(pkgRoot, 'native');
const outDir = join(pkgRoot, 'build', 'Release');
const outFile = join(outDir, 'otlp_mmap_native.node');

function findNodeIncludeDir() {
  const prefix = process.config?.variables?.node_prefix;
  const candidates = [
    process.env.NODE_INCLUDE_DIR,
    prefix ? join(prefix, 'include', 'node') : null,
    '/usr/local/include/node',
    '/usr/include/node',
    '/usr/include/nodejs/src',
    '/usr/include/nodejs/include/node',
  ].filter(Boolean);

  for (const dir of candidates) {
    if (existsSync(join(dir, 'node_api.h'))) {
      return dir;
    }
  }
  throw new Error(
    `Could not locate node_api.h in any of: ${candidates.join(', ')}. ` +
      'Install Node development headers or set NODE_INCLUDE_DIR.',
  );
}

const nodeIncludeDir = findNodeIncludeDir();
mkdirSync(outDir, { recursive: true });

const sources = [join(nativeDir, 'addon.cpp')];
const headers = [
  join(nativeDir, 'protocol.hpp'),
  join(nativeDir, 'tlv.hpp'),
  join(nativeDir, 'codecs.hpp'),
  join(nativeDir, 'mmap_writer.hpp'),
  join(nativeDir, 'mmap_reader.hpp'),
];

// Skip rebuild if output is newer than all sources and headers (unless FORCE_REBUILD=1).
if (!process.env.FORCE_REBUILD && existsSync(outFile)) {
  const outMtime = statSync(outFile).mtimeMs;
  const allInputs = [...sources, ...headers.filter((h) => existsSync(h))];
  const newestInput = Math.max(...allInputs.map((f) => statSync(f).mtimeMs));
  if (outMtime >= newestInput) {
    console.log(`[build-native] Up-to-date: ${outFile}`);
    process.exit(0);
  }
}

const cxx = process.env.CXX || 'g++';
const isDarwin = process.platform === 'darwin';

const args = [
  '-std=c++20',
  '-O3',
  '-DNDEBUG',
  '-DNAPI_VERSION=9',
  '-DBUILDING_NODE_EXTENSION',
  '-fPIC',
  '-shared',
  '-Wall',
  '-Wextra',
  '-Werror',
  '-Wpedantic',
  '-Wno-unused-function',
  `-I${nodeIncludeDir}`,
  `-I${nativeDir}`,
  ...sources,
  '-o',
  outFile,
];

if (isDarwin) {
  args.push('-undefined', 'dynamic_lookup');
} else {
  args.push('-pthread');
}

console.log(`[build-native] Compiling with ${cxx} (headers: ${nodeIncludeDir})`);
execFileSync(cxx, args, { stdio: 'inherit' });
console.log(`[build-native] Built ${outFile}`);
