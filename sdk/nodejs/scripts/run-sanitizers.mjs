#!/usr/bin/env node
/**
 * Compiles and executes native/sanitizer_test.cpp under C++20 AddressSanitizer +
 * UndefinedBehaviorSanitizer (ASan+UBSan) and ThreadSanitizer (TSan).
 */
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const nativeDir = resolve(__dirname, '..', 'native');
const src = join(nativeDir, 'sanitizer_test.cpp');
const cxx = process.env.CXX || 'g++';

const tmp = mkdtempSync(join(tmpdir(), 'otlp-mmap-san-build-'));
try {
  const commonFlags = [
    '-std=c++20',
    '-O1',
    '-g',
    '-fno-omit-frame-pointer',
    '-Wall',
    '-Wextra',
    '-Werror',
    '-Wpedantic',
    '-pthread',
    `-I${nativeDir}`,
  ];

  // 1. ASan + UBSan
  const asanBin = join(tmp, 'sanitizer_test_asan_ubsan');
  console.log(`[sanitizers] Building ASan+UBSan with ${cxx}...`);
  execFileSync(
    cxx,
    [
      ...commonFlags,
      '-fsanitize=address,undefined',
      '-fno-sanitize-recover=all',
      src,
      '-o',
      asanBin,
    ],
    { stdio: 'inherit' },
  );
  console.log('[sanitizers] Running ASan+UBSan...');
  execFileSync(asanBin, [], {
    stdio: 'inherit',
    env: {
      ...process.env,
      ASAN_OPTIONS: process.env.ASAN_OPTIONS || 'detect_leaks=1:strict_string_checks=1:abort_on_error=1',
      UBSAN_OPTIONS: process.env.UBSAN_OPTIONS || 'print_stacktrace=1:halt_on_error=1',
    },
  });

  // 2. TSan (`-Wno-tsan` suppresses GCC's diagnostic on `std::atomic_thread_fence`)
  const tsanBin = join(tmp, 'sanitizer_test_tsan');
  console.log(`[sanitizers] Building TSan with ${cxx}...`);
  execFileSync(
    cxx,
    [...commonFlags, '-fsanitize=thread', '-Wno-tsan', src, '-o', tsanBin],
    { stdio: 'inherit' },
  );
  console.log('[sanitizers] Running TSan...');
  execFileSync(tsanBin, [], {
    stdio: 'inherit',
    env: {
      ...process.env,
      TSAN_OPTIONS: process.env.TSAN_OPTIONS || 'halt_on_error=1:second_deadlock_stack=1',
    },
  });

  console.log('[sanitizers] ASan+UBSan and TSan passed with zero errors.');
} finally {
  rmSync(tmp, { recursive: true, force: true });
}
