#![deny(unsafe_code)]

use otlp_mmap_core::file::{MmapReader, MmapWriter, OverflowConfig, OverflowMode};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, feature_flags};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[test]
fn block_mode_achieves_zero_drops_with_futex_backpressure_wakeup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("block_lossless.otlp");

    let cfg = FileConfig::minimal_conformance();
    let mut ov = OverflowConfig::uniform(OverflowMode::Block);
    ov.dead_collector_ms = 5000;
    let writer = Arc::new(MmapWriter::create_with_overflow(&path, cfg, ov).unwrap());
    assert_ne!(
        writer.header().feature_flags & feature_flags::HAS_BACKPRESSURE_WAKEUP,
        0,
        "HAS_BACKPRESSURE_WAKEUP must be enabled for blocking modes"
    );

    let mut reader = MmapReader::open(&path).unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));

    let rx_count = Arc::clone(&received);
    let rx_done = Arc::clone(&done);
    let consumer = std::thread::spawn(move || {
        while !rx_done.load(Ordering::Acquire) || reader.has_any_data() {
            reader.update_collector_heartbeat();
            let n = reader
                .drain_all_lanes(64, 64 * 1024, |_codec, _sig, _payload| {
                    rx_count.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            if n == 0 {
                reader.wait_for_data();
            } else {
                // Brief sleep to guarantee producer hits full 4 KiB ring and enters backpressure wait.
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    });

    let total_frames = 400usize;
    let payload = [0xABu8; 96];
    for _ in 0..total_frames {
        writer
            .write_mpsc(SignalKind::Traces, CodecId::CompactBinary, &payload)
            .expect("Block mode must not drop while collector is draining");
    }
    writer.close();
    done.store(true, Ordering::Release);
    consumer.join().unwrap();

    let st = writer.stats();
    assert_eq!(received.load(Ordering::Relaxed), total_frames);
    assert_eq!(st.dropped_frames, 0);
    assert_eq!(st.lane_dropped_frames[1], 0);
    assert!(
        st.backpressure_waits > 0,
        "expected producer to enter backpressure wait at least once on 4 KiB ring"
    );
}

#[test]
fn block_timeout_fails_open_within_deadline_when_collector_stalled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("block_timeout.otlp");

    let cfg = FileConfig::minimal_conformance();
    let mut ov = OverflowConfig::uniform(OverflowMode::BlockTimeout);
    ov.timeout_ms = 15;
    ov.dead_collector_ms = 5000;
    let writer = MmapWriter::create_with_overflow(&path, cfg, ov).unwrap();
    let _reader = MmapReader::open(&path).unwrap(); // Attached, heartbeat fresh, but NOT draining

    let payload = [0xCDu8; 200];
    let mut dropped = 0usize;
    let t0 = Instant::now();
    for _ in 0..40 {
        if writer
            .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &payload)
            .is_err()
        {
            dropped += 1;
            break;
        }
    }
    let elapsed = t0.elapsed();
    assert_eq!(dropped, 1);
    assert!(
        elapsed >= Duration::from_millis(10) && elapsed < Duration::from_millis(500),
        "expected bounded timeout ~15ms, got {elapsed:?}"
    );
    let st = writer.stats();
    assert_eq!(st.dropped_frames, 1);
    assert_eq!(st.lane_dropped_frames[2], 1);
    assert!(st.backpressure_waits >= 1);
}

#[test]
fn block_mode_fails_open_fast_when_collector_heartbeat_is_stale() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dead_collector.otlp");

    let cfg = FileConfig::minimal_conformance();
    let mut ov = OverflowConfig::uniform(OverflowMode::Block);
    ov.dead_collector_ms = 100;
    let writer = MmapWriter::create_with_overflow(&path, cfg, ov).unwrap();
    // Attach then immediately drop reader without updating heartbeat; wait >120 ms so heartbeat is stale.
    let reader = MmapReader::open(&path).unwrap();
    drop(reader);
    std::thread::sleep(Duration::from_millis(130));

    let payload = [0xEEu8; 200];
    let t0 = Instant::now();
    let mut failed = false;
    for _ in 0..40 {
        if writer
            .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &payload)
            .is_err()
        {
            failed = true;
            break;
        }
    }
    assert!(failed, "stale collector heartbeat must fail-open to Full");
    assert!(
        t0.elapsed() < Duration::from_millis(200),
        "dead-collector fast-fail must not hang"
    );
}

#[test]
fn watermark_shedding_detects_fill_and_tracks_shed_frames() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shed_watermark.otlp");

    let cfg = FileConfig::minimal_conformance(); // 4 KiB MPSC per lane
    let ov = OverflowConfig {
        shed_watermark_pct: 75,
        ..Default::default()
    };
    let writer = MmapWriter::create_with_overflow(&path, cfg, ov).unwrap();

    assert!(!writer.is_above_shed_watermark(None, SignalKind::Logs));
    // Fill ~3.2 KiB (>75% of 4 KiB)
    let payload = [0x55u8; 200];
    for _ in 0..16 {
        writer
            .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &payload)
            .unwrap();
    }
    assert!(
        writer.is_above_shed_watermark(None, SignalKind::Logs),
        "expected Logs lane > 75% full"
    );
    assert!(
        !writer.is_above_shed_watermark(None, SignalKind::Metrics),
        "Metrics lane must stay unaffected by Logs fill"
    );

    writer.record_shed(SignalKind::Logs, 128);
    let st = writer.stats();
    assert_eq!(st.shed_frames, 1);
    assert_eq!(st.dropped_frames, 1);
    assert_eq!(st.lane_dropped_frames[2], 1);
}

#[test]
fn multi_file_priority_metadata_round_trips_and_validates() {
    use otlp_mmap_core::layout::{FileHeader, FilePriority};

    let dir = tempfile::tempdir().unwrap();
    let audit_path = dir.path().join("audit.otlp");
    let mut cfg = FileConfig::minimal_conformance();
    cfg.file_priority = FilePriority::Critical;
    cfg.request_collector_backpressure_block = true;

    let writer = MmapWriter::create(&audit_path, cfg).unwrap();
    assert_ne!(
        writer.header().feature_flags & feature_flags::HAS_FILE_PRIORITY,
        0
    );
    assert_eq!(writer.header().file_priority(), FilePriority::Critical);
    assert!(writer.header().requests_collector_backpressure_block());

    let reader = MmapReader::open(&audit_path).unwrap();
    assert_eq!(reader.header().file_priority(), FilePriority::Critical);
    assert!(reader.header().requests_collector_backpressure_block());

    // Invalid priority byte (>= 4) MUST be rejected by FileHeader::decode
    let mut bad = writer.header().clone();
    bad.reserved_0 = 9;
    let raw = bad.encode();
    assert!(FileHeader::decode(&raw).is_err());

    // Non-zero reserved_0 when HAS_FILE_PRIORITY is unset MUST still be rejected
    let mut legacy_bad = writer.header().clone();
    legacy_bad.feature_flags &= !feature_flags::HAS_FILE_PRIORITY;
    legacy_bad.reserved_0 = 1;
    let raw2 = legacy_bad.encode();
    assert!(FileHeader::decode(&raw2).is_err());
}
