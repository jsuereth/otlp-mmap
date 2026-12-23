import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  truncateSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { ValueType } from '@opentelemetry/api';
import {
  AggKind,
  CodecId,
  DictKind,
  FeatureFlags,
  initOtlpMmap,
  native,
  ProducerState,
  SignalKind,
  SpanEventKind,
  Temporality,
  timeInputToUnixNano,
  ValKind,
  WriteStatus,
} from '../dist/index.js';

function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-sec-'));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function withTempDirAsync(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-sec-'));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function createMinimalFile(dir, name = 'base.otlp') {
  const file = join(dir, name);
  const w = new native.MmapWriter({ path: file, preset: 'minimal' });
  w.shutdown();
  return file;
}

describe('Security Regression Suite (N-01 .. N-11)', () => {
  // ==========================================================================
  // N-01: Unvalidated Shared-Memory Offsets & Layout Overflows
  // ==========================================================================
  describe('N-01: Shared-memory offsets & layout overflow validation', () => {
    it('rejects dict_offset < 448, OOB dict_offset, and overlapping lane regions on attach/drain', () =>
      withTempDir((dir) => {
        const baseFile = createMinimalFile(dir);
        const orig = readFileSync(baseFile);

        // 1. dict_offset == 0 (overlaps file header)
        const fZero = join(dir, 'dict0.otlp');
        const bZero = Buffer.from(orig);
        bZero.writeBigUInt64LE(0n, 32);
        writeFileSync(fZero, bZero);
        assert.throws(() => new native.MmapWriter({ path: fZero, attach: true }));
        assert.throws(() => native.drainMmapFile(fZero, false));

        // 2. dict_offset near UINT64_MAX (overflows dict_offset + 64)
        const fWrap = join(dir, 'dictwrap.otlp');
        const bWrap = Buffer.from(orig);
        bWrap.writeBigUInt64LE(0xffff_ffff_ffff_ffc0n, 32);
        writeFileSync(fWrap, bWrap);
        assert.throws(() => new native.MmapWriter({ path: fWrap, attach: true }));
        assert.throws(() => native.drainMmapFile(fWrap, false));

        // 3. Overlapping lane regions (lane 1 mpscOffset == lane 0 mpscOffset)
        const fOverlap = join(dir, 'overlap.otlp');
        const bOverlap = Buffer.from(orig);
        const lane0MpscOff = bOverlap.readBigUInt64LE(256 + 24);
        bOverlap.writeBigUInt64LE(lane0MpscOff, 256 + 64 + 24);
        writeFileSync(fOverlap, bOverlap);
        assert.throws(() => new native.MmapWriter({ path: fOverlap, attach: true }), /Overlapping/);
        assert.throws(() => native.drainMmapFile(fOverlap, false), /Overlapping/);

        // 4. Out-of-bounds MPSC shard offset
        const fOob = join(dir, 'oob-mpsc.otlp');
        const bOob = Buffer.from(orig);
        bOob.writeBigUInt64LE(BigInt(orig.length + 4096), 256 + 24);
        writeFileSync(fOob, bOob);
        assert.throws(() => new native.MmapWriter({ path: fOob, attach: true }), /out of file bounds/);
        assert.throws(() => native.drainMmapFile(fOob, false), /out of file bounds/);
      }));

    it('rejects overflowing capacities in open_create()', () =>
      withTempDir((dir) => {
        const file = join(dir, 'overflow.otlp');
        // align_up(0xffff_ffff_ffff_ffc1n, 64) overflows uint64_t
        assert.throws(
          () =>
            new native.MmapWriter({
              path: file,
              initialDictCapacity: 0xffff_ffff_ffff_ffc1n,
            }),
          /overflow/i,
        );
        // dict_offset + init_dict_cap exceeds off_t::max() (INT64_MAX)
        assert.throws(
          () =>
            new native.MmapWriter({
              path: file,
              initialDictCapacity: 1n << 63n,
              maxDictBytes: 1n << 63n,
            }),
          /overflow/i,
        );
        // Very large non-overflowing capacity fails mmap cleanly and cleans up temp file (N-04/N-06)
        assert.throws(
          () =>
            new native.MmapWriter({
              path: file,
              initialDictCapacity: 1n << 60n,
              maxDictBytes: 1n << 60n,
            }),
        );
        assert.equal(readdirSync(dir).length, 0, 'temp file must be unlinked on open_create failure');
        assert.throws(
          () =>
            new native.MmapWriter({
              path: file,
              maxDictBytes: 1024, // < 4096
            }),
          />= 4096/,
        );
        assert.throws(
          () =>
            new native.MmapWriter({
              path: file,
              lanes: [
                { numSpscShards: 16, spscShardCapacity: 2 ** 60, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
                { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
                { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
              ],
            }),
          /overflow/i,
        );
      }));

    it('rejects corrupt dict_cap == 0, invalid dict_end, and remap past fstat size (no infinite loop / SIGBUS)', () =>
      withTempDir((dir) => {
        const baseFile = createMinimalFile(dir);
        const orig = readFileSync(baseFile);
        const dictOff = Number(orig.readBigUInt64LE(32));

        // 1. cur_cap == 0 (would infinite-loop in old doubling loop)
        const fCap0 = join(dir, 'cap0.otlp');
        const bCap0 = Buffer.from(orig);
        bCap0.writeBigUInt64LE(0n, dictOff + 16);
        writeFileSync(fCap0, bCap0);
        const wCap0 = new native.MmapWriter({ path: fCap0, attach: true });
        assert.throws(() => wCap0.internString('boom'), /Corrupt dictionary capacity/);
        wCap0.shutdown();

        // 2. cur_end < 64
        const fEndSmall = join(dir, 'endsmall.otlp');
        const bEndSmall = Buffer.from(orig);
        bEndSmall.writeBigUInt64LE(16n, dictOff + 0);
        writeFileSync(fEndSmall, bEndSmall);
        const wEndSmall = new native.MmapWriter({ path: fEndSmall, attach: true });
        assert.throws(() => wEndSmall.internString('boom'), /Corrupt dictionary end/);
        wEndSmall.shutdown();

        // 3. cur_cap inflated far beyond backing file size (would SIGBUS without fstat check)
        const fBigCap = join(dir, 'bigcap.otlp');
        const bBigCap = Buffer.from(orig);
        bBigCap.writeBigUInt64LE(1024n * 1024n, dictOff + 16);
        writeFileSync(fBigCap, bBigCap);
        const wBigCap = new native.MmapWriter({ path: fBigCap, attach: true });
        assert.throws(() => wBigCap.internString('boom'), /Backing file smaller/);
        wBigCap.shutdown();
      }));
  });

  // ==========================================================================
  // N-02: OOB Reads, Signed-Overflow UB & Infinite OOM Loop in drain_mmap_file
  // ==========================================================================
  describe('N-02: drain_mmap_file bounds, alignment, INT32_MIN & full-ring sweep cap', () => {
    it('rejects INT32_MIN reservation length, unaligned head, unaligned WRAP_PADDING, and OOB frame', () =>
      withTempDir((dir) => {
        const baseFile = createMinimalFile(dir);
        const orig = readFileSync(baseFile);
        const mpscOff = Number(orig.readBigUInt64LE(256 + 24)); // lane 0 MPSC
        const dataOff = mpscOff + 192;

        // 1. INT32_MIN (-2147483648) at MPSC head
        const fIntMin = join(dir, 'intmin.otlp');
        const bIntMin = Buffer.from(orig);
        bIntMin.writeInt32LE(-2147483648, dataOff);
        writeFileSync(fIntMin, bIntMin);
        assert.throws(() => native.drainMmapFile(fIntMin, true), /Invalid MPSC negative/);

        // 2. Unaligned MPSC head
        const fUnaligned = join(dir, 'unaligned-head.otlp');
        const bUnaligned = Buffer.from(orig);
        bUnaligned.writeBigUInt64LE(3n, mpscOff + 64);
        writeFileSync(fUnaligned, bUnaligned);
        assert.throws(() => native.drainMmapFile(fUnaligned, false), /Unaligned MPSC head/);

        // 3. Unaligned WRAP_PADDING frame_len (not multiple of 8)
        const fPad = join(dir, 'bad-pad.otlp');
        const bPad = Buffer.from(orig);
        bPad.writeInt32LE(12, dataOff);
        bPad[dataOff + 4] = CodecId.WRAP_PADDING;
        bPad[dataOff + 5] = SignalKind.PADDING;
        writeFileSync(fPad, bPad);
        assert.throws(() => native.drainMmapFile(fPad, false), /Invalid MPSC WRAP_PADDING/);

        // 4. Frame at end of ring whose aligned_len extends past cap (OOB read)
        const fOob = join(dir, 'oob-frame.otlp');
        const bOob = Buffer.from(orig);
        bOob.writeBigUInt64LE(4080n, mpscOff + 64); // 16 bytes left in 4096 B ring
        bOob.writeInt32LE(64, dataOff + 4080); // 64 > 16 remaining!
        bOob[dataOff + 4084] = CodecId.COMPACT_BINARY;
        bOob[dataOff + 4085] = SignalKind.METRICS;
        writeFileSync(fOob, bOob);
        assert.throws(() => native.drainMmapFile(fOob, false), /extends past shard boundary/);
      }));

    it('drains a 100%-full MPSC ring with cap/2 incremental zeroing without infinite OOM loop', () =>
      withTempDir((dir) => {
        const baseFile = createMinimalFile(dir);
        const buf = Buffer.from(readFileSync(baseFile));
        const mpscOff = Number(buf.readBigUInt64LE(256 + 24));
        const cap = Number(buf.readBigUInt64LE(256 + 32)); // 4096
        const dataOff = mpscOff + 192;

        // Fill 100% of the 4096 B MPSC ring with 64-byte frames (64 frames * 64 B = 4096 B)
        for (let off = 0; off < cap; off += 64) {
          buf.writeInt32LE(64, dataOff + off);
          buf[dataOff + off + 4] = CodecId.COMPACT_BINARY;
          buf[dataOff + off + 5] = SignalKind.METRICS;
          buf.writeUInt16LE(0, dataOff + off + 6);
        }
        buf.writeBigUInt64LE(BigInt(cap), mpscOff + 128); // tail = 4096

        const fullFile = join(dir, 'full-mpsc.otlp');
        writeFileSync(fullFile, buf);

        // advanceHeads = false MUST terminate after 64 frames (no infinite lapping!)
        const snapRo = native.drainMmapFile(fullFile, false);
        assert.equal(snapRo.metricsFrames.length, 64);

        // advanceHeads = true MUST drain all 64 frames and zero the ring cleanly
        const snapRw = native.drainMmapFile(fullFile, true);
        assert.equal(snapRw.metricsFrames.length, 64);

        // Subsequent drain sees 0 frames (all zeroed)
        const snapEmpty = native.drainMmapFile(fullFile, true);
        assert.equal(snapEmpty.metricsFrames.length, 0);
      }));
  });

  // ==========================================================================
  // N-03: Detached ArrayBuffer UAF & tl_scratch / attrScratch Re-entrancy
  // ==========================================================================
  describe('N-03: Detached ArrayBuffer UAF & scratch buffer re-entrancy', () => {
    it('copies traceId/spanId before JS getters can detach backing ArrayBuffer', () =>
      withTempDir((dir) => {
        const file = join(dir, 'detach.otlp');
        const writer = new native.MmapWriter({ path: file, preset: 'minimal' });
        const scopeRef = writer.internScope({ name: 'detach' });

        const tidAb = new ArrayBuffer(16);
        const tid = new Uint8Array(tidAb);
        tid.fill(0xab);
        const sidAb = new ArrayBuffer(8);
        const sid = new Uint8Array(sidAb);
        sid.fill(0xcd);

        // Getter on timestampNs detaches both ArrayBuffers after traceId/spanId extraction!
        const evilEvent = {
          eventKind: SpanEventKind.END_SPAN,
          scopeRef,
          traceId: tid,
          spanId: sid,
          get timestampNs() {
            tidAb.transfer();
            sidAb.transfer();
            return 12345n;
          },
          statusCode: 1,
        };
        assert.equal(writer.writeSpanEvent(evilEvent), WriteStatus.Ok);

        // Same for writeLogEvent spanContext flags getter detaching ArrayBuffer
        const ltidAb = new ArrayBuffer(16);
        const ltid = new Uint8Array(ltidAb);
        ltid.fill(0x11);
        const lsidAb = new ArrayBuffer(8);
        const lsid = new Uint8Array(lsidAb);
        lsid.fill(0x22);
        assert.equal(
          writer.writeLogEvent({
            severityNumber: 9,
            scopeRef,
            timeUnixNano: 555n,
            spanContext: {
              traceId: ltid,
              spanId: lsid,
              get flags() {
                ltidAb.transfer();
                lsidAb.transfer();
                return 1;
              },
            },
            body: 'after-detach',
          }),
          WriteStatus.Ok,
        );

        writer.shutdown();
        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.tracesFrames.length, 1);
        const decSpan = native.decodeSpanEventFrame(snap.tracesFrames[0].rawFrame);
        assert.deepEqual(decSpan.traceId, Buffer.alloc(16, 0xab));
        assert.deepEqual(decSpan.spanId, Buffer.alloc(8, 0xcd));

        assert.equal(snap.logsFrames.length, 1);
        const decLog = native.decodeLogEventFrame(snap.logsFrames[0].rawFrame);
        assert.deepEqual(decLog.spanContext.traceId, Buffer.alloc(16, 0x11));
        assert.deepEqual(decLog.spanContext.spanId, Buffer.alloc(8, 0x22));
      }));

    it('guards C++ tl_scratch() and TS attrScratch against re-entrant JS property getters', async () =>
      withTempDirAsync(async (dir) => {
        const file = join(dir, 'reentrant.otlp');
        const sdk = initOtlpMmap({ path: file, preset: 'light' });
        const tracer = sdk.tracerProvider.getTracer('reentrant');
        const span = tracer.startSpan('outer');

        // Re-entrant JS getter triggering nested encodeAttrsFast + native write mid-encoding!
        const outerAttrs = {
          first: 'alpha',
          get trigger() {
            span.setAttributes({ innerKey: 'innerVal' });
            return 'beta';
          },
          last: 'gamma',
        };
        span.setAttributes(outerAttrs);
        span.end();
        await sdk.shutdown();

        const snap = native.drainMmapFile(file, true);
        const strings = new Map(
          snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
        );
        const updates = snap.tracesFrames
          .map((f) => native.decodeSpanEventFrame(f.rawFrame))
          .filter((ev) => ev.eventKind === SpanEventKind.UPDATE_ATTRIBUTES);
        assert.equal(updates.length, 2);

        const attrMaps = updates.map((ev) =>
          Object.fromEntries(ev.attributes.map((a) => [strings.get(a.keyRef), a.value])),
        );
        assert.deepEqual(attrMaps[0], { innerKey: 'innerVal' });
        assert.deepEqual(attrMaps[1], { first: 'alpha', trigger: 'beta', last: 'gamma' });
      }));
  });

  // ==========================================================================
  // N-04: Symlink Overwrite, Mode 0660, Atomic Rename, O_CLOEXEC & setWaitState
  // ==========================================================================
  describe('N-04: Symlink defense, permissions, atomic create, O_CLOEXEC & setWaitState', () => {
    it('refuses symlinks in create, attach, drain, and setWaitState without touching victim', () =>
      withTempDir((dir) => {
        const victim = join(dir, 'victim.txt');
        writeFileSync(victim, 'DO-NOT-TOUCH');
        const link = join(dir, 'evil.otlp');
        symlinkSync(victim, link);

        assert.throws(() => new native.MmapWriter({ path: link, preset: 'minimal' }), /symlink/i);
        assert.throws(() => new native.MmapWriter({ path: link, attach: true }));
        assert.throws(() => native.drainMmapFile(link, false));
        assert.throws(() => native.setWaitState(link, 1));
        assert.equal(readFileSync(victim, 'utf8'), 'DO-NOT-TOUCH');
      }));

    it('creates files with non-world-accessible mode <= 0660, atomically via rename (new inode), and O_CLOEXEC', () =>
      withTempDir((dir) => {
        const file = join(dir, 'perm.otlp');
        const w1 = new native.MmapWriter({ path: file, preset: 'minimal' });
        const st1 = statSync(file);
        assert.equal(st1.mode & 0o007, 0, 'file must not have world rwx bits');
        assert.equal(st1.mode & 0o111, 0, 'file must not be executable');

        // Verify O_CLOEXEC: a spawned child process must not inherit the writable mmap FD
        if (process.platform === 'linux') {
          const childFds = execFileSync(
            process.execPath,
            [
              '-e',
              `const fs = require('node:fs');
               const links = fs.readdirSync('/proc/self/fd').map(f => {
                 try { return fs.readlinkSync('/proc/self/fd/' + f); } catch { return ''; }
               });
               process.stdout.write(JSON.stringify(links));`,
            ],
            { encoding: 'utf8' },
          );
          assert.ok(!childFds.includes('perm.otlp'), 'mmap FD leaked across exec (missing O_CLOEXEC)');
        }

        // Recreating over existing path MUST replace atomically via rename (new inode, no in-place O_TRUNC!)
        const w2 = new native.MmapWriter({ path: file, preset: 'minimal' });
        const st2 = statSync(file);
        assert.notEqual(st2.ino, st1.ino, 'atomic create must replace file with a new inode');

        w1.shutdown();
        w2.shutdown();
      }));

    it('rejects small files (< 132 B) and directories in setWaitState / drain / attach (no SIGBUS)', () =>
      withTempDir((dir) => {
        const tiny = join(dir, 'tiny.otlp');
        writeFileSync(tiny, Buffer.alloc(64));
        assert.throws(() => native.setWaitState(tiny, 1), /regular file >= 132/);
        assert.throws(() => native.drainMmapFile(tiny, false));
        assert.throws(() => new native.MmapWriter({ path: tiny, attach: true }));
        assert.throws(() => native.setWaitState(dir, 1));
        assert.throws(() => native.drainMmapFile(dir, false));
      }));
  });

  // ==========================================================================
  // N-05: Cyclic __tlvKind: 10 Stack Overflow & Safe Utility Callbacks
  // ==========================================================================
  describe('N-05: Cyclic __tlvKind: 10 depth cap & safe utility callbacks', () => {
    it('rejects self-referential { __tlvKind: 10, value: self } without C++ stack overflow', () => {
      const cyclic = { __tlvKind: ValKind.ARRAY };
      cyclic.value = cyclic;
      assert.throws(() => {
        native.encodeLogEventFrame({
          severityNumber: 9,
          scopeRef: 64,
          timeUnixNano: 1n,
          body: cyclic,
        });
      }, /depth exceeds 64/);
    });

    it('utility callbacks nowUnixNano / generateTraceId / generateSpanId succeed cleanly', () => {
      assert.ok(native.nowUnixNano() > 0n);
      assert.equal(native.generateTraceId().length, 16);
      assert.equal(native.generateSpanId().length, 8);
    });
  });

  // ==========================================================================
  // N-06: Post-Shutdown Safety, FD Cleanup & Bounded Dict Spinlock Timeout
  // ==========================================================================
  describe('N-06: Lifecycle, FD cleanup & stale dict lock timeout', () => {
    it('rejects post-shutdown dict writes, prevents drain() reverting CLOSED, and closes FDs on shutdown', () =>
      withTempDir((dir) => {
        const countFds = () =>
          process.platform === 'linux' ? readdirSync('/proc/self/fd').length : 0;
        const before = countFds();

        const file = join(dir, 'lifecycle.otlp');
        const w = new native.MmapWriter({ path: file, preset: 'minimal' });
        w.internString('before-close');
        w.shutdown();

        // FDs must be released immediately on shutdown(), without waiting for GC
        if (process.platform === 'linux') {
          const after = countFds();
          assert.ok(after <= before + 1, `FD leaked after shutdown: before=${before}, after=${after}`);
        }

        // Dict operations MUST be rejected after shutdown
        assert.throws(() => w.internString('after-close'), /closed/i);
        assert.throws(() => w.internResource({ attributes: { a: 1 } }), /closed/i);
        assert.throws(() => w.internScope({ name: 's' }), /closed/i);
        assert.throws(
          () =>
            w.internMetricRef({
              scopeRef: 64,
              nameRef: 64,
              aggKind: AggKind.SUM,
              temporality: Temporality.CUMULATIVE,
            }),
          /closed/i,
        );
        assert.throws(() => w.internAttributeSet({ a: 1 }), /closed/i);

        // Flush / write return Closed, drain() does NOT revert CLOSED -> DRAINING
        assert.equal(w.flushMetrics(), WriteStatus.Closed);
        w.drain();
        assert.equal(w.getStats().producerState, ProducerState.CLOSED);

        const snap = native.drainMmapFile(file, false);
        assert.equal(snap.header.producerState, ProducerState.CLOSED);
      }));

    it('times out cleanly instead of hanging when cross-process dict write_lock is stale', () =>
      withTempDir((dir) => {
        const file = createMinimalFile(dir, 'stalelock.otlp');
        const buf = Buffer.from(readFileSync(file));
        const dictOff = Number(buf.readBigUInt64LE(32));
        // Simulate dead peer leaving write_lock = 1
        buf.writeUInt32LE(1, dictOff + 24);
        writeFileSync(file, buf);

        const w = new native.MmapWriter({ path: file, attach: true, dictLockTimeoutMs: 50 });
        const t0 = Date.now();
        assert.throws(() => w.internString('should-timeout'), /Timed out acquiring dictionary/);
        const elapsed = Date.now() - t0;
        assert.ok(elapsed < 2000, `dict lock timeout took too long: ${elapsed}ms`);
        w.shutdown();
      }));
  });

  // ==========================================================================
  // N-07: Bounded String Caches & No-Throw SDK Emission Guarantee
  // ==========================================================================
  describe('N-07: Bounded string caches & no-throw SDK emission', () => {
    it('bounds string caches and drops cleanly without throwing on dict full / oversized / invalid inputs', async () =>
      withTempDirAsync(async (dir) => {
        const file = join(dir, 'nothrow.otlp');
        const sdk = initOtlpMmap({
          path: file,
          preset: 'minimal',
          initialDictCapacity: 4096,
          maxDictBytes: 4096, // Tiny dict to trigger Dict Full quickly!
          maxStringCache: 16,
          metricsFlushIntervalMs: 2,
          heartbeatIntervalMs: 0,
        });

        const tracer = sdk.tracerProvider.getTracer('t');
        const meter = sdk.meterProvider.getMeter('m');
        const logger = sdk.loggerProvider.getLogger('l');
        const counter = meter.createCounter('c', { valueType: ValueType.INT });

        // 1. Exhaust dictionary with high-cardinality keys — MUST NOT THROW!
        assert.doesNotThrow(() => {
          for (let i = 0; i < 400; i++) {
            const s = tracer.startSpan(`span-${i}`, {
              attributes: { [`unique_key_${i}_padding_to_fill_dict_fast`]: `val-${i}` },
            });
            s.setAttribute(`attr_key_${i}_extra`, 'x');
            s.end();
            counter.add(1, { [`metric_key_${i}_padding`]: i });
            logger.emit({
              eventName: `evt_${i}_padding_name`,
              severityNumber: 9,
              body: `log-${i}`,
              attributes: { [`log_key_${i}_padding`]: 'v' },
            });
          }
        });

        // 2. Oversized >65535B string, invalid severityNumber=999, depth > 64 — MUST NOT THROW!
        let deep = 'x';
        for (let i = 0; i < 70; i++) deep = [deep];
        assert.doesNotThrow(() => {
          const s = tracer.startSpan('x'.repeat(70000));
          assert.equal(s.spanContext().traceId.length, 32);
          s.updateName('y'.repeat(70000));
          s.addEvent('z'.repeat(70000));
          s.end();
          logger.emit({
            severityNumber: 999,
            body: deep,
          });
        });

        const stats = sdk.client.getStats();
        assert.ok(stats.droppedFrames > 0n, 'expected droppedFrames > 0 after dict full & invalid inputs');
        await sdk.shutdown();
      }));
  });

  // ==========================================================================
  // N-08: N-API Input Validation, double->u64 UB, Enum Narrowing & Aliasing
  // ==========================================================================
  describe('N-08: N-API argc, numeric bounds, enum narrowing, aliasing & preAttrsBuf validation', () => {
    it('rejects missing argc, double>=2^64, lossy BigInts, and enum narrowing wraparound', () =>
      withTempDir((dir) => {
        const file = join(dir, 'napi.otlp');
        const w = new native.MmapWriter({ path: file, preset: 'minimal' });
        const id24 = Buffer.alloc(24, 1);

        // Missing argc on native methods & codecs
        assert.throws(() => w.writeMeasurement());
        assert.throws(() => w.recordMetricBatched());
        assert.throws(() => w.recordMetricFast());
        assert.throws(() => w.startSpanFast());
        assert.throws(() => w.setAttributeFast());
        assert.throws(() => w.updateAttributesFast());
        assert.throws(() => w.addEventFast());
        assert.throws(() => w.updateNameFast());
        assert.throws(() => w.setStatusFast());
        assert.throws(() => w.endSpanFast());
        assert.throws(() => w.writeLogFast());
        assert.throws(() => w.writeSpanEvent());
        assert.throws(() => w.writeLogEvent());
        assert.throws(() => w.writeRawPayload());
        assert.throws(() => native.encodeFileHeader());
        assert.throws(() => native.decodeFileHeader());
        assert.throws(() => native.encodeLaneDescriptor());
        assert.throws(() => native.decodeLaneDescriptor());
        assert.throws(() => native.encodeDictEntry());
        assert.throws(() => native.decodeDictEntry());
        assert.throws(() => native.encodeMeasurementFrame());
        assert.throws(() => native.decodeMeasurementFrame());
        assert.throws(() => native.encodeSpanEventFrame());
        assert.throws(() => native.decodeSpanEventFrame());
        assert.throws(() => native.encodeLogEventFrame());
        assert.throws(() => native.decodeLogEventFrame());
        assert.throws(() => native.encodeSoaMetricsFrame());
        assert.throws(() => native.decodeSoaMetricsFrame());
        assert.throws(() => native.drainMmapFile());
        assert.throws(() => native.setWaitState());

        // double >= 2^64, NaN, negative, lossy BigInt
        assert.throws(() => w.updateHeartbeat(1e30));
        assert.throws(() => w.updateHeartbeat(-1));
        assert.throws(() => w.updateHeartbeat(Number.NaN));
        assert.throws(() => w.updateHeartbeat(1n << 64n));
        assert.throws(() => w.updateHeartbeat(-1n));
        assert.throws(() => w.recordMetricFast(64, Number.NaN, false));
        assert.throws(() => w.recordMetricFast(64, 1n << 63n, false));

        // Enum narrowing wraparound (256 must NOT silently wrap to 0!)
        assert.throws(() => w.writeLogFast(64, 256), /severity_number/);
        assert.throws(
          () => w.writeLogEvent({ scopeRef: 64, severityNumber: 256, timeUnixNano: 1n }),
          /severity_number/,
        );
        assert.throws(() => w.startSpanFast(id24, 64, 's', 256), /span_kind/);
        assert.throws(() => w.setStatusFast(64, id24, 256), /status_code/);
        assert.throws(() => w.endSpanFast(64, id24, 256), /status_code/);

        // Malformed preAttrsBuf must be rejected instead of spliced raw into shared memory
        const badPre = Buffer.from([0x01, 0x00, 0x3f, 0x00, 0x00, 0x00, 0x00]); // reserved tag bits
        assert.throws(() => w.updateAttributesFast(64, id24, badPre, badPre.length));
        const truncPre = Buffer.from([0x05, 0x00, 0x02, 0x40, 0x00, 0x00, 0x00]); // claims 5 attrs
        assert.throws(() => w.updateAttributesFast(64, id24, truncPre, truncPre.length));

        w.shutdown();
      }));

    it('handles outIdBuf24 === parentIdBuf24 aliasing safely in startSpanFast without corrupting parentSpanId', () =>
      withTempDir((dir) => {
        const file = join(dir, 'alias.otlp');
        const w = new native.MmapWriter({ path: file, preset: 'minimal' });
        const scopeRef = w.internScope({ name: 'alias' });

        const shared = Buffer.concat([
          Buffer.from('0102030405060708090a0b0c0d0e0f10', 'hex'),
          Buffer.from('b1b2b3b4b5b6b7b8', 'hex'),
        ]);
        const origParentTrace = Buffer.from(shared.subarray(0, 16));
        const origParentSpan = Buffer.from(shared.subarray(16, 24));

        // Pass the exact same Buffer for BOTH outIdBuf24 and parentIdBuf24
        assert.equal(w.startSpanFast(shared, scopeRef, 'child', 1, shared, 1), WriteStatus.Ok);
        w.shutdown();

        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.tracesFrames.length, 1);
        const ev = native.decodeSpanEventFrame(snap.tracesFrames[0].rawFrame);
        assert.deepEqual(ev.traceId, origParentTrace);
        assert.deepEqual(ev.parentSpanId, origParentSpan);
        assert.deepEqual(ev.spanId, shared.subarray(16, 24));
        assert.notDeepEqual(ev.spanId, origParentSpan);
      }));
  });

  // ==========================================================================
  // N-09: SoA Batcher uint32 Underflow & Recursive Split -> Codec 0x01 Fallback
  // ==========================================================================
  describe('N-09: SoA batcher underflow guard & recursive split fallback', () => {
    it('handles maxFrameSize=64 (where max_sz-128 would underflow) and falls back to Codec 0x01', () =>
      withTempDir((dir) => {
        const file = join(dir, 'tiny-frame.otlp');
        const w = new native.MmapWriter({
          path: file,
          useColumnarMetrics: true,
          lanes: [
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 64, defaultCodec: CodecId.COLUMNAR_SOA },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 64, defaultCodec: CodecId.COMPACT_BINARY },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 64, defaultCodec: CodecId.COMPACT_BINARY },
          ],
        });
        const scopeRef = w.internScope({ name: 'tiny' });
        const metricRef = w.internMetricRef({
          scopeRef,
          name: 'm',
          aggKind: AggKind.SUM,
          temporality: Temporality.CUMULATIVE,
        });
        const kRef = w.internString('k');

        // 1. Bare rows on maxFrameSize=64 flush immediately without uint32 underflow
        for (let i = 0; i < 3; i++) {
          assert.equal(w.recordMetricFast(metricRef, i + 1, false, BigInt(1000 + i), 0), WriteStatus.Ok);
        }
        // 2. Rows with 1 int attr exceed 64 B in SoA (~69 B) but fit in Codec 0x01 (48 B) -> fallback!
        for (let i = 0; i < 2; i++) {
          assert.equal(
            w.recordMetricBatched({
              metricRef,
              timeUnixNano: BigInt(2000 + i),
              isDouble: false,
              value: BigInt(10 + i),
              attributes: [{ keyRef: kRef, value: 42 }],
            }),
            WriteStatus.Ok,
          );
        }
        assert.equal(w.flushMetrics(), WriteStatus.Ok);
        w.shutdown();

        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.header.droppedFrames, 0n);
        assert.equal(snap.metricsFrames.length, 5);
        assert.equal(snap.metricsFrames[3].codecId, CodecId.COMPACT_BINARY);
        assert.equal(snap.metricsFrames[4].codecId, CodecId.COMPACT_BINARY);
      }));

    it('recursively splits oversized SoA batches down to multiple valid frames without dropping halves', () =>
      withTempDir((dir) => {
        const file = join(dir, 'split-soa.otlp');
        const w = new native.MmapWriter({
          path: file,
          useColumnarMetrics: true,
          lanes: [
            { numSpscShards: 0, mpscCapacity: 8192, maxFrameSize: 160, defaultCodec: CodecId.COLUMNAR_SOA },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: CodecId.COMPACT_BINARY },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: CodecId.COMPACT_BINARY },
          ],
        });
        const scopeRef = w.internScope({ name: 'split' });
        const metricRef = w.internMetricRef({
          scopeRef,
          name: 'm',
          aggKind: AggKind.SUM,
          temporality: Temporality.CUMULATIVE,
        });
        const kRef = w.internString('k');

        for (let i = 0; i < 8; i++) {
          assert.equal(
            w.recordMetricBatched({
              metricRef,
              timeUnixNano: BigInt(1000 + i),
              isDouble: false,
              value: BigInt(i),
              attributes: [{ keyRef: kRef, value: `val-${i}-payload` }],
            }),
            WriteStatus.Ok,
          );
        }
        assert.equal(w.flushMetrics(), WriteStatus.Ok);
        w.shutdown();

        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.header.droppedFrames, 0n);
        let totalRows = 0;
        for (const f of snap.metricsFrames) {
          if (f.codecId === CodecId.COLUMNAR_SOA) {
            totalRows += native.decodeSoaMetricsFrame(f.rawFrame).length;
          } else {
            native.decodeMeasurementFrame(f.rawFrame);
            totalRows += 1;
          }
        }
        assert.equal(totalRows, 8);
      }));
  });

  // ==========================================================================
  // N-10: Pre-Allocation OOM Amplification & NaN Validation Bypasses
  // ==========================================================================
  describe('N-10: Pre-allocation OOM guard & NaN validation', () => {
    it('rejects crafted huge counts on tiny buffers without OOM allocation', () => {
      // 1. AttributeSet claiming 65535 attrs in 12 bytes
      const badAttrSet = Buffer.alloc(16);
      badAttrSet.writeUInt32LE(12, 0);
      badAttrSet[4] = DictKind.ATTRIBUTE_SET;
      badAttrSet.writeUInt16LE(65535, 8);
      assert.throws(() => native.decodeDictEntry(badAttrSet), /Truncated/);

      // 2. LogEvent with ARRAY body claiming 65535 elements in 3 bytes
      const badLog = Buffer.alloc(32);
      badLog.writeInt32LE(27, 0);
      badLog[4] = CodecId.COMPACT_BINARY;
      badLog[5] = SignalKind.LOGS;
      badLog[8] = 0x10; // HAS_BODY
      badLog[9] = 9; // severity
      badLog[24] = ValKind.ARRAY;
      badLog.writeUInt16LE(65535, 25);
      assert.throws(() => native.decodeLogEventFrame(badLog), /Truncated/);

      // 3. SoA header claiming 65535 wide_vals in 40 bytes
      const badSoa = Buffer.alloc(48);
      badSoa.writeInt32LE(48, 0);
      badSoa[4] = CodecId.COLUMNAR_SOA;
      badSoa[5] = SignalKind.METRICS;
      badSoa.writeUInt16LE(1, 8); // row_count = 1
      badSoa.writeUInt16LE(0x03, 10); // DELTA_TS_U32 | UNIFORM_REF
      badSoa.writeUInt16LE(65535, 26); // wide_val_count = 65535
      assert.throws(() => native.decodeSoaMetricsFrame(badSoa));
    });

    it('rejects NaN/Inf in MetricRef boundaries/quantiles (encode & decode) and Counter/Histogram', async () =>
      withTempDirAsync(async (dir) => {
        // Encode rejects NaN / Infinity
        assert.throws(() =>
          native.encodeDictEntry({
            kind: DictKind.METRIC_REF,
            scopeRef: 64,
            nameRef: 64,
            aggKind: AggKind.EXPLICIT_HISTOGRAM,
            temporality: Temporality.CUMULATIVE,
            boundaries: [Number.NaN],
          }),
        );
        assert.throws(() =>
          native.encodeDictEntry({
            kind: DictKind.METRIC_REF,
            scopeRef: 64,
            nameRef: 64,
            aggKind: AggKind.SUMMARY,
            temporality: Temporality.CUMULATIVE,
            quantiles: [Number.NaN],
          }),
        );

        // Decode rejects raw NaN boundary & quantile
        const goodHist = Buffer.from(
          native.encodeDictEntry({
            kind: DictKind.METRIC_REF,
            scopeRef: 64,
            nameRef: 64,
            aggKind: AggKind.EXPLICIT_HISTOGRAM,
            temporality: Temporality.CUMULATIVE,
            boundaries: [1.0],
          }),
        );
        goodHist.writeDoubleLE(Number.NaN, 8 + 32 + 4);
        assert.throws(() => native.decodeDictEntry(goodHist));

        const goodSum = Buffer.from(
          native.encodeDictEntry({
            kind: DictKind.METRIC_REF,
            scopeRef: 64,
            nameRef: 64,
            aggKind: AggKind.SUMMARY,
            temporality: Temporality.CUMULATIVE,
            quantiles: [0.5],
          }),
        );
        goodSum.writeDoubleLE(Number.NaN, 8 + 32 + 4);
        assert.throws(() => native.decodeDictEntry(goodSum));

        // TS Counter & Histogram ignore NaN, Infinity, -Infinity, negative
        const file = join(dir, 'nan-metrics.otlp');
        const sdk = initOtlpMmap({ path: file, preset: 'minimal', heartbeatIntervalMs: 0 });
        const meter = sdk.meterProvider.getMeter('nan-test');
        const counter = meter.createCounter('c', { valueType: ValueType.INT });
        const hist = meter.createHistogram('h', { valueType: ValueType.DOUBLE });
        counter.add(Number.NaN);
        counter.add(Number.POSITIVE_INFINITY);
        counter.add(-1);
        hist.record(Number.NaN);
        hist.record(Number.NEGATIVE_INFINITY);
        hist.record(-0.5);
        await sdk.shutdown();

        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.metricsFrames.length, 0);
      }));
  });

  // ==========================================================================
  // N-11: Prototype Leakage, Duplicate Collectors, Unhandled Rejections,
  //       Invalid Timestamps, BigInt/Circular Attrs & Stale WeakMap
  // ==========================================================================
  describe('N-11: Prototype isolation, observables, timestamps & WeakMap staleness', () => {
    it('does not leak Object.prototype properties into TLV attributes or KVLIST', () => {
      Object.prototype.__pollutedTestKey = 'leaked';
      try {
        const frame = native.encodeLogEventFrame({
          severityNumber: 9,
          scopeRef: 64,
          timeUnixNano: 1n,
          body: { ownKey: 'ok' },
          attributes: { a: 1 },
        });
        const dec = native.decodeLogEventFrame(frame);
        assert.equal(dec.attributes.length, 1);
        assert.equal(dec.body.length, 1);
      } finally {
        delete Object.prototype.__pollutedTestKey;
      }
    });

    it('registers observable collector once per MmapMeter and isolates throwing callbacks', async () =>
      withTempDirAsync(async (dir) => {
        const file = join(dir, 'obs.otlp');
        const sdk = initOtlpMmap({
          path: file,
          preset: 'minimal',
          observableIntervalMs: 0,
          heartbeatIntervalMs: 0,
        });
        const meter = sdk.meterProvider.getMeter('obs-meter');
        let calls = 0;
        const g1 = meter.createObservableGauge('g1');
        const g2 = meter.createObservableGauge('g2');
        const g3 = meter.createObservableGauge('g3');
        g1.addCallback((res) => {
          calls++;
          res.observe(1);
        });
        g2.addCallback(() => {
          throw new Error('sync boom');
        });
        g3.addCallback(async () => {
          throw new Error('async boom');
        });

        await sdk.client.collectObservables();
        assert.equal(calls, 1, 'collector must run once per tick, not O(N) times');
        await sdk.shutdown();
      }));

    it('guards invalid/negative timestamps and non-JSON-serializable arrays cleanly', async () =>
      withTempDirAsync(async (dir) => {
        // Invalid/negative TimeInputs must never throw RangeError
        assert.ok(timeInputToUnixNano(new Date('invalid')) > 0n);
        assert.ok(timeInputToUnixNano(Number.NaN) > 0n);
        assert.equal(timeInputToUnixNano(-5000), 0n);
        assert.equal(timeInputToUnixNano([-10, 0]), 0n);

        // BigInt / circular arrays in metric attributes must not throw JSON.stringify TypeError
        const file = join(dir, 'json-safe.otlp');
        const sdk = initOtlpMmap({ path: file, preset: 'minimal', heartbeatIntervalMs: 0 });
        const meter = sdk.meterProvider.getMeter('json-meter');
        const counter = meter.createCounter('c');
        const circ = [];
        circ.push(circ);
        assert.doesNotThrow(() => {
          counter.add(1, { bigArr: [1n, 2n] });
          counter.add(1, { circ });
        });
        await sdk.shutdown();
      }));

    it('does not serve stale WeakMap entries when reused attribute objects are mutated', async () =>
      withTempDirAsync(async (dir) => {
        const file = join(dir, 'mutable-attrs.otlp');
        const sdk = initOtlpMmap({ path: file, preset: 'light', heartbeatIntervalMs: 0 });
        const tracer = sdk.tracerProvider.getTracer('mut-t');
        const meter = sdk.meterProvider.getMeter('mut-m');
        const counter = meter.createCounter('mut.c', { valueType: ValueType.INT });

        // 1. Mutable span attributes object (hit twice to promote to WeakMap, then mutate!)
        const spanAttrs = { step: 'v1' };
        const span = tracer.startSpan('op');
        span.setAttributes(spanAttrs); // 1st hit (sentinel)
        span.setAttributes(spanAttrs); // 2nd hit (promoted to WeakMap)
        spanAttrs.step = 'v2';
        span.setAttributes(spanAttrs); // 3rd hit MUST detect mutation and emit 'v2'!
        span.end();

        // 2. Mutable metric attributes object + frozen fast-path object
        const metricAttrs = { route: '/old' };
        counter.add(1, metricAttrs);
        counter.add(1, metricAttrs);
        metricAttrs.route = '/new';
        counter.add(1, metricAttrs);

        const frozenAttrs = Object.freeze({ route: '/frozen' });
        counter.add(1, frozenAttrs);
        counter.add(1, frozenAttrs);

        await sdk.shutdown();

        const snap = native.drainMmapFile(file, true);
        const strings = new Map(
          snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
        );
        const updates = snap.tracesFrames
          .map((f) => native.decodeSpanEventFrame(f.rawFrame))
          .filter((ev) => ev.eventKind === SpanEventKind.UPDATE_ATTRIBUTES);
        assert.equal(updates.length, 3);
        assert.equal(updates[0].attributes[0].value, 'v1');
        assert.equal(updates[1].attributes[0].value, 'v1');
        assert.equal(updates[2].attributes[0].value, 'v2', 'mutated span attrs must not return stale v1');

        const metricRows = snap.metricsFrames.flatMap((f) => native.decodeSoaMetricsFrame(f.rawFrame));
        assert.equal(metricRows.length, 5);
        assert.equal(metricRows[0].attrSetRef, metricRows[1].attrSetRef);
        assert.notEqual(
          metricRows[2].attrSetRef,
          metricRows[1].attrSetRef,
          'mutated metric attrs must not reuse stale attrSetRef',
        );
        assert.equal(metricRows[3].attrSetRef, metricRows[4].attrSetRef);
        assert.ok(strings.size > 0);
      }));
  });

  // ==========================================================================
  // Multi-byte UTF-8 boundary preservation across all N-API stack-buffer fast paths
  // ==========================================================================
  describe('N-API UTF-8 stack-buffer boundary handling', () => {
    it('never silently truncates 2/3/4-byte UTF-8 chars at 256B and 512B stack-buffer boundaries', () =>
      withTempDir((dir) => {
        const file = join(dir, 'utf8-boundaries.otlp');
        const w = new native.MmapWriter({ path: file, preset: 'light' });
        const scopeRef = w.internScope({ resourceRef: 0, name: 'utf8-scope' });
        const traceId = Buffer.alloc(16, 1);
        const spanId = Buffer.alloc(8, 2);

        const suffixes = [
          { ch: 'é', bytes: 2 },
          { ch: '€', bytes: 3 },
          { ch: '🚀', bytes: 4 },
        ];

        // 1. intern_js_string (char stack_buf[256]): exercise total UTF-8 byte lengths 251..257
        const internedCases = [];
        for (const { ch, bytes } of suffixes) {
          for (let totalBytes = 251; totalBytes <= 257; totalBytes += 1) {
            const s = 'a'.repeat(totalBytes - bytes) + ch;
            assert.equal(Buffer.byteLength(s, 'utf8'), totalBytes);
            const ref = w.internString(s);
            assert.ok(ref > 0);
            internedCases.push({ ref, expected: s });
          }
        }

        // 2. write_js_lp_str (span name), encode_js_any_value_direct (log body),
        //    and encode_js_tlv_attr_direct (inline string attr): char stack_buf[512], lengths 507..513
        const lpExpected = [];
        const bodyExpected = [];
        const attrExpected = [];
        for (const { ch, bytes } of suffixes) {
          for (let totalBytes = 507; totalBytes <= 513; totalBytes += 1) {
            const s = 'b'.repeat(totalBytes - bytes) + ch;
            assert.equal(Buffer.byteLength(s, 'utf8'), totalBytes);
            lpExpected.push(s);
            bodyExpected.push(s);
            attrExpected.push(s);

            const stSpan = w.writeSpanEvent({
              eventKind: SpanEventKind.START_SPAN,
              scopeRef,
              traceId,
              spanId,
              timeUnixNano: 1000n,
              spanKind: 1,
              name: s,
              attributes: { utf8Val: s },
            });
            assert.equal(stSpan, WriteStatus.Ok);

            const stLog = w.writeLogEvent({
              scopeRef,
              timeUnixNano: 2000n,
              severityNumber: 9,
              severityText: s,
              body: s,
              attributes: { logUtf8: s },
            });
            assert.equal(stLog, WriteStatus.Ok);
          }
        }

        w.shutdown();

        const snap = native.drainMmapFile(file, true);
        const dictStrings = new Map(
          snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
        );

        for (const { ref, expected } of internedCases) {
          assert.equal(
            dictStrings.get(ref),
            expected,
            `intern_js_string truncated UTF-8 string of length ${Buffer.byteLength(expected, 'utf8')}`,
          );
        }

        const spans = snap.tracesFrames.map((f) => native.decodeSpanEventFrame(f.rawFrame));
        assert.equal(spans.length, lpExpected.length);
        for (let i = 0; i < spans.length; i += 1) {
          assert.equal(spans[i].name, lpExpected[i], `write_js_lp_str (span name) mismatch at ${i}`);
          assert.equal(
            spans[i].attributes[0].value,
            attrExpected[i],
            `encode_js_tlv_attr_direct (span attr) mismatch at ${i}`,
          );
        }

        const logs = snap.logsFrames.map((f) => native.decodeLogEventFrame(f.rawFrame));
        assert.equal(logs.length, bodyExpected.length);
        for (let i = 0; i < logs.length; i += 1) {
          assert.equal(logs[i].severityText, lpExpected[i], `write_js_lp_str (log severityText) mismatch at ${i}`);
          assert.equal(logs[i].body, bodyExpected[i], `encode_js_any_value_direct (log body) mismatch at ${i}`);
          assert.equal(
            logs[i].attributes[0].value,
            attrExpected[i],
            `encode_js_tlv_attr_direct (log attr) mismatch at ${i}`,
          );
        }
      }));
  });

  // ==========================================================================
  // Ring alignment, u64 wraparound, reader atomic snapshots & hard bounds
  // ==========================================================================
  describe('Ring alignment, u64 wraparound, mmap_reader bounds & ctor new.target', () => {
    it('rejects invoking MmapWriter without new without creating any file', () =>
      withTempDir((dir) => {
        const file = join(dir, 'no-new.otlp');
        assert.throws(
          () => native.MmapWriter({ path: file, preset: 'minimal' }),
          { name: 'TypeError', message: /without 'new'/ },
        );
        assert.equal(readdirSync(dir).length, 0);
      }));

    it('rejects unaligned SPSC and MPSC tails on attach (prevents 4-byte OOB wrap-pad & atomic_ref UB)', () =>
      withTempDir((dir) => {
        // 1. MPSC unaligned tails: 4092 (cap - 4, 4-byte OOB wrap-pad vector) and 3 (atomic_ref UB)
        const baseFile = createMinimalFile(dir, 'mpsc-base.otlp');
        const orig = readFileSync(baseFile);
        const mpscOff = Number(orig.readBigUInt64LE(256 + 24));

        for (const badTail of [4092n, 3n, 1n]) {
          const f = join(dir, `mpsc-bad-tail-${badTail}.otlp`);
          const b = Buffer.from(orig);
          b.writeBigUInt64LE(badTail, mpscOff + 128);
          writeFileSync(f, b);
          assert.throws(
            () => new native.MmapWriter({ path: f, attach: true }),
            /Unaligned MPSC/,
          );
        }

        // 2. SPSC unaligned tail: 4092 and 5
        const spscFile = join(dir, 'spsc-base.otlp');
        const sw = new native.MmapWriter({
          path: spscFile,
          lanes: [
            { numSpscShards: 1, spscShardCapacity: 4096, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
          ],
        });
        sw.shutdown();
        const spscOrig = readFileSync(spscFile);
        const spscBase = Number(spscOrig.readBigUInt64LE(256 + 8));

        for (const badTail of [4092n, 5n]) {
          const f = join(dir, `spsc-bad-tail-${badTail}.otlp`);
          const b = Buffer.from(spscOrig);
          b.writeBigUInt64LE(badTail, spscBase + 64);
          writeFileSync(f, b);
          assert.throws(
            () => new native.MmapWriter({ path: f, attach: true }),
            /Unaligned SPSC/,
          );
        }
      }));

    it('rejects non-zero frame_flags, non-exact WRAP_PADDING, and SPSC tail regression in drainMmapFile', () =>
      withTempDir((dir) => {
        const spscFile = join(dir, 'reader-checks.otlp');
        const sw = new native.MmapWriter({
          path: spscFile,
          lanes: [
            { numSpscShards: 1, spscShardCapacity: 4096, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
            { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 512, defaultCodec: 1 },
          ],
        });
        sw.shutdown();
        const orig = readFileSync(spscFile);
        const spscOff = Number(orig.readBigUInt64LE(256 + 8));
        const spscData = spscOff + 128;
        const mpscOff = Number(orig.readBigUInt64LE(256 + 24));
        const mpscData = mpscOff + 192;

        // 1. SPSC non-zero frame_flags
        {
          const f = join(dir, 'spsc-flags.otlp');
          const b = Buffer.from(orig);
          b.writeInt32LE(16, spscData);
          b[spscData + 4] = CodecId.COMPACT_BINARY;
          b[spscData + 5] = SignalKind.METRICS;
          b.writeUInt16LE(1, spscData + 6);
          b.writeBigUInt64LE(16n, spscOff + 64);
          writeFileSync(f, b);
          assert.throws(() => native.drainMmapFile(f, false), /Non-zero SPSC frame_flags/);
        }

        // 2. MPSC non-zero frame_flags
        {
          const f = join(dir, 'mpsc-flags.otlp');
          const b = Buffer.from(orig);
          b.writeInt32LE(16, mpscData);
          b[mpscData + 4] = CodecId.COMPACT_BINARY;
          b[mpscData + 5] = SignalKind.METRICS;
          b.writeUInt16LE(0x00ff, mpscData + 6);
          writeFileSync(f, b);
          assert.throws(() => native.drainMmapFile(f, false), /Non-zero MPSC frame_flags/);
        }

        // 3. Aligned WRAP_PADDING that does NOT reach exact cap (off=0, pad_len=64 != 4096)
        {
          const f = join(dir, 'spsc-short-pad.otlp');
          const b = Buffer.from(orig);
          b.writeInt32LE(64, spscData);
          b[spscData + 4] = CodecId.WRAP_PADDING;
          b[spscData + 5] = SignalKind.PADDING;
          b.writeUInt16LE(0, spscData + 6);
          b.writeBigUInt64LE(64n, spscOff + 64);
          writeFileSync(f, b);
          assert.throws(() => native.drainMmapFile(f, false), /Invalid SPSC WRAP_PADDING/);
        }
        {
          const f = join(dir, 'mpsc-short-pad.otlp');
          const b = Buffer.from(orig);
          b.writeInt32LE(64, mpscData);
          b[mpscData + 4] = CodecId.WRAP_PADDING;
          b[mpscData + 5] = SignalKind.PADDING;
          b.writeUInt16LE(0, mpscData + 6);
          writeFileSync(f, b);
          assert.throws(() => native.drainMmapFile(f, false), /Invalid MPSC WRAP_PADDING/);
        }

        // 4. SPSC avail_tail < start_head regression
        {
          const f = join(dir, 'spsc-regress.otlp');
          const b = Buffer.from(orig);
          b.writeBigUInt64LE(128n, spscOff + 0);  // head = 128
          b.writeBigUInt64LE(64n, spscOff + 64);  // tail = 64 < head!
          writeFileSync(f, b);
          assert.throws(() => native.drainMmapFile(f, false), /regressed below head/);
        }
      }));

    it('enforces MAX_FILE_SIZE (256 MiB), MAX_DICT_ENTRY_BYTES (64 KiB), and u64::MAX cursor wraparound', () =>
      withTempDir((dir) => {
        const baseFile = createMinimalFile(dir, 'bounds-base.otlp');
        const orig = readFileSync(baseFile);

        // 1. Oversized sparse file (> 256 MiB) rejected before mmap
        const bigFile = join(dir, 'too-big.otlp');
        writeFileSync(bigFile, orig);
        truncateSync(bigFile, 256 * 1024 * 1024 + 4096);
        assert.throws(() => native.drainMmapFile(bigFile, false), /MAX_FILE_SIZE/);
        assert.throws(() => new native.MmapWriter({ path: bigFile, attach: true }), /MAX_FILE_SIZE/);

        // 2. Oversized dictionary entry (> 64 KiB) rejected by drainMmapFile
        const bigDictFile = join(dir, 'big-dict-entry.otlp');
        const dictOff = Number(orig.readBigUInt64LE(32));
        const bigDictBuf = Buffer.alloc(dictOff + 128 * 1024, 0);
        orig.copy(bigDictBuf, 0, 0, orig.length);
        const hugeEntryLen = 64 * 1024 + 8;
        bigDictBuf.writeBigUInt64LE(BigInt(64 + hugeEntryLen), dictOff + 0); // dict_end
        bigDictBuf.writeBigUInt64LE(1n, dictOff + 8);                        // num_entries
        bigDictBuf.writeBigUInt64LE(BigInt(128 * 1024), dictOff + 16);       // dict_cap
        bigDictBuf.writeUInt32LE(hugeEntryLen, dictOff + 64);                // entry_len > 64 KiB
        bigDictBuf[dictOff + 64 + 4] = DictKind.STRING;
        writeFileSync(bigDictFile, bigDictBuf);
        assert.throws(() => native.drainMmapFile(bigDictFile, false), /Corrupt dictionary entry_len/);

        // 3. Near-UINT64_MAX aligned MPSC cursor (0xFFFF_FFFF_FFFF_FFF8n) must not wrap u64
        const wrapFile = join(dir, 'u64-wrap.otlp');
        const bWrap = Buffer.from(orig);
        const mpscOff = Number(orig.readBigUInt64LE(256 + 24));
        const nearMax = 0xffff_ffff_ffff_fff8n;
        bWrap.writeBigUInt64LE(nearMax, mpscOff + 64);  // head
        bWrap.writeBigUInt64LE(nearMax, mpscOff + 128); // tail
        writeFileSync(wrapFile, bWrap);

        const w = new native.MmapWriter({ path: wrapFile, attach: true });
        const st = w.writeRawPayload(0, CodecId.COMPACT_BINARY, SignalKind.METRICS, Buffer.from([1, 2, 3, 4]));
        assert.equal(st, WriteStatus.Full, 'near-UINT64_MAX cursor must return Full without wrapping');
        w.shutdown();
      }));
  });
});
