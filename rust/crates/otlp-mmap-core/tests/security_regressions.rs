//! Dedicated security regression tests for `otlp-mmap-core` covering findings
//! `R-01`, `R-02`, `R-03`, `R-04`, `R-05`, `R-06` (dict_codec), `R-09` (ring),
//! `R-10`, `R-15`, and `R-17` (core).

use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{
    AggregationKind, DictEntryKind, Temporality, decode_metric_ref_payload, frame_dict_entry,
};
use otlp_mmap_core::error::{DictError, ProtocolError};
use otlp_mmap_core::file::{MmapReader, MmapWriter, peek_file_generation};
use otlp_mmap_core::layout::{
    CodecId, FILE_HEADER_SIZE, FileConfig, LANE_DIR_OFFSET, MAX_DICT_BYTES, MAX_DICT_ENTRY_BYTES,
    MAX_FILE_SIZE, MAX_FRAME_SIZE, MAX_HISTOGRAM_BOUNDARIES, MAX_RING_BYTES, MAX_SUMMARY_QUANTILES,
    SignalKind, checked_align_up, checked_align_up_u64, feature_flags, validate_file_regions,
};
use otlp_mmap_core::ring::SpscConsumer;
use otlp_mmap_core::shm::ShmMapping;
use otlp_mmap_core::wakeup::{ConsumerWakeup, ProducerWakeup, doorbell_socket_path};
use std::fs::OpenOptions;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::tempdir;

/// Helper to create a minimal config with 1 SPSC shard per lane (and optional staging).
fn spsc_test_config(with_staging: bool) -> FileConfig {
    let mut cfg = FileConfig::minimal_conformance();
    cfg.metrics.num_spsc_shards = 1;
    cfg.metrics.spsc_shard_capacity = 4096;
    cfg.traces.num_spsc_shards = 1;
    cfg.traces.spsc_shard_capacity = 4096;
    cfg.logs.num_spsc_shards = 1;
    cfg.logs.spsc_shard_capacity = 4096;
    if with_staging {
        cfg.feature_flags |= feature_flags::HAS_MMAP_STAGED_SOA;
    }
    cfg
}

#[test]
fn r01_atomic_snapshot_copy_isolated_from_concurrent_shm_mutation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("r01_snapshot.otlp");
    let cfg = spsc_test_config(false);
    let writer = MmapWriter::create(&path, cfg).unwrap();

    // Open a raw writable mapping to simulate an adversarial concurrent producer mutating
    // shared memory pages *while* the consumer callback is inspecting the payload slice.
    let raw_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let raw_shm =
        ShmMapping::map_mut_range(&raw_file, 0, writer.header().dict_offset as usize).unwrap();

    // 1. Test `copy_from_shm_relaxed` across all unaligned offsets and lengths, plus OOB.
    let pattern: Vec<u8> = (0u8..96).collect();
    let probe_off = writer.lanes()[0].mpsc_offset as usize + 192;
    raw_shm.write_bytes(probe_off, &pattern);
    for off_delta in 0..16 {
        for len in [0usize, 1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64] {
            let mut dst = vec![0xAAu8; len];
            raw_shm
                .copy_from_shm_relaxed(probe_off + off_delta, &mut dst)
                .unwrap();
            assert_eq!(&dst[..], &pattern[off_delta..off_delta + len]);
        }
    }
    // Zero back the MPSC region before writing real frames.
    raw_shm.zero_bytes(probe_off, 96);
    assert!(
        raw_shm
            .copy_from_shm_relaxed(raw_shm.len() - 4, &mut [0u8; 8])
            .is_err()
    );
    assert!(
        raw_shm
            .copy_from_shm_relaxed(usize::MAX, &mut [0u8; 4])
            .is_err()
    );

    // 2. Write a frame into MPSC, then mutate the live mmap bytes *inside* the drain callback.
    // Because R-01 copies into a consumer-private scratch buffer before invoking the callback,
    // mutating `raw_shm` must NOT alter the `payload` slice observed by the callback.
    let expected_payload = b"immutable-snapshot-payload-1234567890";
    writer
        .write_mpsc(
            SignalKind::Metrics,
            CodecId::CompactBinary,
            expected_payload,
        )
        .unwrap();

    let mut reader = MmapReader::open(&path).unwrap();
    let payload_shm_off = writer.lanes()[0].mpsc_offset as usize + 192 + 8;
    let mut seen = false;
    reader
        .drain_lane(SignalKind::Metrics, 16, 4096, |codec, sig, payload| {
            assert_eq!(codec, CodecId::CompactBinary);
            assert_eq!(sig, SignalKind::Metrics);
            assert_eq!(payload, expected_payload);
            // Adversarial concurrent mutation of live MAP_SHARED bytes!
            raw_shm.write_bytes(payload_shm_off, &[0xFF; 37]);
            // Snapshot slice MUST remain untouched!
            assert_eq!(payload, expected_payload);
            seen = true;
        })
        .unwrap();
    assert!(seen);

    // 3. Same check for SPSC shard!
    let mut lease = writer.lease_spsc_shard(SignalKind::Traces).unwrap();
    lease
        .try_write_no_spill(CodecId::CompactBinary, expected_payload)
        .unwrap();
    let spsc_payload_off = writer.lanes()[1].spsc_base_offset as usize + 128 + 8;
    let mut spsc_seen = false;
    reader
        .drain_lane(SignalKind::Traces, 16, 4096, |_, _, payload| {
            assert_eq!(payload, expected_payload);
            raw_shm.write_bytes(spsc_payload_off, &[0xEE; 37]);
            assert_eq!(payload, expected_payload);
            spsc_seen = true;
        })
        .unwrap();
    assert!(spsc_seen);
}

#[test]
fn r02_unaligned_head_bad_padding_and_u64_wrap_rejected_without_panic() {
    let dir = tempdir().unwrap();

    // Case 1: Unaligned MPSC_HEAD = 1 must be rejected by MmapReader::open (no assert! panic).
    {
        let path = dir.path().join("r02_unaligned_mpsc_head.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let mpsc_head_off = writer.lanes()[0].mpsc_offset as usize + 64;
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();
        shm.atomic_u64(mpsc_head_off).store(1, Ordering::Release);
        let err = MmapReader::open(&path).err().expect("must reject head=1");
        assert!(format!("{err}").contains("alignment"));
    }

    // Case 2: Unaligned SPSC_HEAD = 3 must be rejected by MmapReader::open.
    {
        let path = dir.path().join("r02_unaligned_spsc_head.otlp");
        let writer = MmapWriter::create(&path, spsc_test_config(false)).unwrap();
        let spsc_head_off = writer.lanes()[0].spsc_base_offset as usize;
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();
        shm.atomic_u64(spsc_head_off).store(3, Ordering::Release);
        let err = MmapReader::open(&path).err().expect("must reject head=3");
        assert!(format!("{err}").contains("alignment"));
    }

    // Case 3: Unaligned Padding frame_len = 9 and non-wraparound Padding frame_len = cap - 4 in MPSC.
    {
        let path = dir.path().join("r02_bad_mpsc_padding.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let mut reader = MmapReader::open(&path).unwrap();
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();
        let data_off = writer.lanes()[0].mpsc_offset as usize + 192;

        // Write Padding frame with frame_len = 9 (misaligned)
        shm.write_u8(data_off + 4, CodecId::Padding as u8);
        shm.write_u8(data_off + 5, SignalKind::Padding as u8);
        shm.write_u16_le(data_off + 6, 0);
        shm.atomic_i32(data_off).store(9, Ordering::Release);

        let err = reader
            .drain_lane(SignalKind::Metrics, 16, 4096, |_, _, _| {})
            .unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidFrameLen { len: 9, .. }));

        // Write Padding frame with frame_len = cap - 8 (aligned, but does NOT reach exact cap)
        let cap = writer.lanes()[0].mpsc_capacity as i32;
        shm.atomic_i32(data_off).store(cap - 8, Ordering::Release);
        let err2 = reader
            .drain_lane(SignalKind::Metrics, 16, 4096, |_, _, _| {})
            .unwrap_err();
        assert!(matches!(err2, ProtocolError::InvalidFrameLen { .. }));
    }

    // Case 4: Unaligned Padding frame_len = 9 in SPSC.
    {
        let path = dir.path().join("r02_bad_spsc_padding.otlp");
        let writer = MmapWriter::create(&path, spsc_test_config(false)).unwrap();
        let mut reader = MmapReader::open(&path).unwrap();
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();
        let shard_off = writer.lanes()[0].spsc_base_offset as usize;
        let data_off = shard_off + 128;

        shm.write_i32_le(data_off, 9);
        shm.write_u8(data_off + 4, CodecId::Padding as u8);
        shm.write_u8(data_off + 5, SignalKind::Padding as u8);
        shm.write_u16_le(data_off + 6, 0);
        shm.atomic_u64(shard_off + 64).store(16, Ordering::Release);

        let err = reader
            .drain_lane(SignalKind::Metrics, 16, 4096, |_, _, _| {})
            .unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidFrameLen { len: 9, .. }));
    }

    // Case 5: MPSC_HEAD = u64::MAX - 7 (8-byte aligned!) with an 8-byte frame must NOT wrap u64.
    {
        let path = dir.path().join("r02_u64_wrap.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let mpsc_off = writer.lanes()[0].mpsc_offset as usize;
        let cap = writer.lanes()[0].mpsc_capacity as usize;
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();

        let near_max = u64::MAX - 7; // 0xFFFF_FFFF_FFFF_FFF8, 8-byte aligned!
        assert!(near_max.is_multiple_of(8));
        shm.atomic_u64(mpsc_off + 64)
            .store(near_max, Ordering::Release);
        let slot_off = (near_max & ((cap as u64) - 1)) as usize;
        let pos = mpsc_off + 192 + slot_off;
        shm.write_u8(pos + 4, CodecId::CompactBinary as u8);
        shm.write_u8(pos + 5, SignalKind::Metrics as u8);
        shm.write_u16_le(pos + 6, 0);
        shm.atomic_i32(pos).store(8, Ordering::Release);

        let mut reader = MmapReader::open(&path).unwrap();
        let err = reader
            .drain_lane(SignalKind::Metrics, 16, 4096, |_, _, _| {})
            .unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidLayout(_)));
    }

    // Case 6: Checked ShmMapping helpers return Err instead of panicking on misaligned/OOB offsets.
    {
        let path = dir.path().join("r02_checked_shm.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, FILE_HEADER_SIZE).unwrap();
        assert!(shm.try_atomic_u32(1).is_err());
        assert!(shm.try_atomic_i32(2).is_err());
        assert!(shm.try_atomic_u64(4).is_err());
        assert!(shm.try_atomic_u64(FILE_HEADER_SIZE).is_err());
        assert!(shm.try_read_u8(FILE_HEADER_SIZE).is_err());
        assert!(shm.try_zero_bytes(FILE_HEADER_SIZE - 2, 8).is_err());
        drop(writer);
    }
}

#[cfg(unix)]
#[test]
fn r03_reader_and_peek_reject_symlinks_and_fifos() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempdir().unwrap();
    let real_path = dir.path().join("real.otlp");
    let _writer = MmapWriter::create(&real_path, FileConfig::minimal_conformance()).unwrap();

    // 1. Symlink to a valid .otlp file MUST be rejected by both MmapReader and peek_file_generation.
    let sym_path = dir.path().join("link.otlp");
    std::os::unix::fs::symlink(&real_path, &sym_path).unwrap();
    assert!(peek_file_generation(&sym_path).is_none());
    assert!(MmapReader::open(&sym_path).is_err());

    // 2. FIFO (named pipe) MUST be rejected immediately without blocking!
    let fifo_path = dir.path().join("pipe.otlp");
    let c_fifo = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
    // SAFETY: mkfifo with valid NUL-terminated path and mode 0o600.
    #[allow(unsafe_code)]
    let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");

    let start = std::time::Instant::now();
    assert!(peek_file_generation(&fifo_path).is_none());
    assert!(MmapReader::open(&fifo_path).is_err());
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "FIFO open must never block"
    );
}

#[cfg(unix)]
#[test]
fn r10_r04_atomic_file_creation_0660_no_symlink_clobber_and_no_otrunc_sigbus() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempdir().unwrap();
    let sub = dir.path().join("restricted_dir");
    let target = sub.join("app.otlp");

    // 1. Verify parent dir created with non-world-accessible permissions and file created with 0o660.
    let writer1 = MmapWriter::create(&target, FileConfig::minimal_conformance()).unwrap();
    let file_mode = std::fs::symlink_metadata(&target)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(file_mode, 0o660, "expected 0o660 file mode");
    let dir_mode = std::fs::symlink_metadata(&sub)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        dir_mode & 0o007,
        0,
        "parent dir must not be world-accessible"
    );

    // 2. Keep an active reader mapped on writer1's inode, then create writer2 at the SAME path.
    // Because MmapWriter uses atomic temp-file + rename() (NEVER O_TRUNC), reader1's mapped inode
    // stays intact (zero SIGBUS!) while `target` now points to writer2's new inode.
    writer1
        .write_mpsc(
            SignalKind::Metrics,
            CodecId::CompactBinary,
            b"from-writer-1",
        )
        .unwrap();
    let mut reader1 = MmapReader::open(&target).unwrap();
    let writer2 = MmapWriter::create(&target, FileConfig::minimal_conformance()).unwrap();
    assert_ne!(
        writer1.header().file_generation,
        writer2.header().file_generation
    );
    let mut drained = Vec::new();
    reader1
        .drain_lane(SignalKind::Metrics, 8, 4096, |_, _, p| {
            drained.push(p.to_vec());
        })
        .unwrap();
    assert_eq!(drained, vec![b"from-writer-1".to_vec()]);

    // 3. Symlink planted at target path must be atomically replaced, NEVER followed to clobber victim!
    let victim = dir.path().join("victim.txt");
    std::fs::write(&victim, b"DO_NOT_OVERWRITE").unwrap();
    let sym_target = dir.path().join("clobber.otlp");
    std::os::unix::fs::symlink(&victim, &sym_target).unwrap();
    let _writer3 = MmapWriter::create(&sym_target, FileConfig::minimal_conformance()).unwrap();
    assert_eq!(std::fs::read(&victim).unwrap(), b"DO_NOT_OVERWRITE");
    assert!(
        std::fs::symlink_metadata(&sym_target)
            .unwrap()
            .file_type()
            .is_file()
    );
}

#[test]
fn r05_hard_ceilings_and_dict_reader_budgets_enforced() {
    let dir = tempdir().unwrap();

    // 1. Oversized sparse file (> MAX_FILE_SIZE = 256 MiB) rejected before mapping!
    {
        let path = dir.path().join("r05_sparse_huge.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        drop(writer);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.set_len(MAX_FILE_SIZE + 4096).unwrap();
        drop(f);

        assert!(peek_file_generation(&path).is_none());
        let err = MmapReader::open(&path)
            .err()
            .expect("must reject > 256 MiB sparse file");
        assert!(format!("{err}").contains("MAX_FILE_SIZE"));
    }

    // 2. validate_file_regions rejects excessive max_dict_bytes, max_frame_size, and total ring bytes.
    {
        let path = dir.path().join("r05_layout.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let mut hdr = writer.header().clone();
        let mut lanes = writer.lanes().clone();
        let valid_len = hdr.dict_offset + 4096;
        assert!(validate_file_regions(&hdr, &lanes, valid_len).is_ok());

        // Exceeds MAX_DICT_BYTES
        hdr.max_dict_bytes = MAX_DICT_BYTES + 4096;
        assert!(validate_file_regions(&hdr, &lanes, valid_len).is_err());
        hdr.max_dict_bytes = 64 * 1024;

        // Exceeds MAX_FRAME_SIZE
        lanes[0].mpsc_capacity = MAX_RING_BYTES;
        lanes[0].max_frame_size = MAX_FRAME_SIZE + 8;
        assert!(validate_file_regions(&hdr, &lanes, MAX_FILE_SIZE).is_err());
    }

    // 3. DictionaryReader enforces max_dict_bytes, MAX_DICT_ENTRY_BYTES, cur_cap=u64::MAX safety,
    //    and per-file cache byte budget.
    {
        let path = dir.path().join("r05_dict_budgets.otlp");
        let mut cfg = FileConfig::minimal_conformance();
        cfg.initial_dict_capacity = 4096;
        cfg.max_dict_bytes = 4096;
        let writer = MmapWriter::create(&path, cfg).unwrap();
        let s1 = writer.dict().intern_string("alpha-0123456789").unwrap();
        let s2 = writer.dict().intern_string("beta-0123456789").unwrap();
        let s3 = writer.dict().intern_string("gamma-0123456789").unwrap();

        let dict_file = OpenOptions::new().read(true).open(&path).unwrap();
        // Tight cache budget (64 bytes): allows reading all strings while capping cached_bytes!
        let reader =
            DictionaryReader::open_with_budgets(dict_file, writer.header().dict_offset, 4096, 64)
                .unwrap();
        assert_eq!(reader.get_string(s1).unwrap().as_str(), "alpha-0123456789");
        assert_eq!(reader.get_string(s2).unwrap().as_str(), "beta-0123456789");
        assert_eq!(reader.get_string(s3).unwrap().as_str(), "gamma-0123456789");
        assert!(reader.cached_bytes() <= 64);

        // dict_ref beyond max_dict_bytes (4096) rejected cleanly
        assert!(matches!(
            reader.get_string(4096),
            Err(DictError::InvalidRef(4096))
        ));

        // Corrupt dict capacity to u64::MAX and entry_len to MAX_DICT_ENTRY_BYTES + 8
        let rw = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let file_len = rw.metadata().unwrap().len() as usize;
        let shm = ShmMapping::map_mut_range(&rw, 0, file_len).unwrap();
        let dict_off = writer.header().dict_offset as usize;
        shm.atomic_u64(dict_off + 16)
            .store(u64::MAX, Ordering::Release);
        shm.atomic_u32(dict_off + s3 as usize)
            .store((MAX_DICT_ENTRY_BYTES + 8) as u32, Ordering::Release);

        // Uncached s3 with oversized entry_len MUST be rejected, and cur_cap = u64::MAX must not fail/hang.
        assert!(matches!(
            reader.get_string(s3),
            Err(DictError::InvalidRef(_))
        ));
    }
}

#[test]
fn r06_dict_codec_caps_histogram_boundaries_and_summary_quantiles() {
    fn build_metric_ref_payload(kind: AggregationKind, count: u16) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&64u32.to_le_bytes()); // scope_ref
        p.extend_from_slice(&64u32.to_le_bytes()); // name_ref
        p.extend_from_slice(&0u32.to_le_bytes()); // description_ref
        p.extend_from_slice(&0u32.to_le_bytes()); // unit_ref
        p.extend_from_slice(&0u64.to_le_bytes()); // start_time_unix_nano
        p.push(kind as u8);
        p.push(Temporality::Cumulative as u8);
        p.push(0); // agg_flags
        p.push(0); // reserved_0
        p.extend_from_slice(&0u16.to_le_bytes()); // allowed_count
        p.extend_from_slice(&0u16.to_le_bytes()); // meta_count
        p.extend_from_slice(&count.to_le_bytes());
        p.extend_from_slice(&0u16.to_le_bytes()); // reserved
        for i in 0..count {
            let v = match kind {
                AggregationKind::ExplicitHistogram => i as f64,
                AggregationKind::Summary => (i as f64) / (count as f64),
                _ => unreachable!(),
            };
            p.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        p
    }

    // Boundary cap: 1024 passes, 1025 rejected.
    let ok_hist = build_metric_ref_payload(
        AggregationKind::ExplicitHistogram,
        MAX_HISTOGRAM_BOUNDARIES as u16,
    );
    assert!(decode_metric_ref_payload(&ok_hist).is_ok());

    let bad_hist = build_metric_ref_payload(
        AggregationKind::ExplicitHistogram,
        (MAX_HISTOGRAM_BOUNDARIES + 1) as u16,
    );
    assert!(matches!(
        decode_metric_ref_payload(&bad_hist),
        Err(ProtocolError::InvalidLayout(_))
    ));

    // Quantile cap: 64 passes, 65 rejected.
    let ok_sum = build_metric_ref_payload(AggregationKind::Summary, MAX_SUMMARY_QUANTILES as u16);
    assert!(decode_metric_ref_payload(&ok_sum).is_ok());

    let bad_sum =
        build_metric_ref_payload(AggregationKind::Summary, (MAX_SUMMARY_QUANTILES + 1) as u16);
    assert!(matches!(
        decode_metric_ref_payload(&bad_sum),
        Err(ProtocolError::InvalidLayout(_))
    ));

    // Sanity check framing helper uses checked alignment.
    assert!(frame_dict_entry(DictEntryKind::String, b"ok").is_ok());
}

#[test]
fn r09_spsc_tail_regressed_below_head_detected_and_does_not_spin() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("r09_spsc_backwards_tail.otlp");
    let writer = MmapWriter::create(&path, spsc_test_config(false)).unwrap();
    let shard_off = writer.lanes()[0].spsc_base_offset as usize;

    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let shm = ShmMapping::map_mut_range(&f, 0, writer.header().dict_offset as usize).unwrap();
    // Set head = 64, tail = 32 (regressed below head!)
    shm.atomic_u64(shard_off).store(64, Ordering::Release);
    shm.atomic_u64(shard_off + 64).store(32, Ordering::Release);

    let mut consumer = SpscConsumer::attach(&shm, shard_off, 4096, 512, false).unwrap();
    // Must report NO data (prevents wait_for_data() busy-spin!)
    assert!(!consumer.has_data(&shm));
    // And drain() must return fatal ProtocolError so collector quarantines the file.
    let err = consumer.drain(&shm, 16, 4096, |_, _, _| {}).unwrap_err();
    assert!(matches!(err, ProtocolError::InvalidLayout(_)));
}

#[cfg(unix)]
#[test]
fn r15_uds_doorbell_hardening_no_unchecked_unlink_0660_rotation_safe_and_drain_flood() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixDatagram;

    let dir = tempdir().unwrap();
    let mmap_path = dir.path().join("doorbell.otlp");
    let sock_path = doorbell_socket_path(&mmap_path);

    // 1. Regular file at `<path>.sock` MUST NOT be unlinked!
    std::fs::write(&sock_path, b"precious").unwrap();
    let w_refused = ConsumerWakeup::new(&mmap_path, feature_flags::HAS_UDS_DOORBELL, Some(20));
    assert!(!w_refused.has_uds_socket());
    assert_eq!(std::fs::read(&sock_path).unwrap(), b"precious");
    drop(w_refused);
    assert_eq!(std::fs::read(&sock_path).unwrap(), b"precious");
    std::fs::remove_file(&sock_path).unwrap();

    // 2. Symlink at `<path>.sock` MUST NOT be unlinked!
    let victim = dir.path().join("sock_victim");
    std::fs::write(&victim, b"keep").unwrap();
    std::os::unix::fs::symlink(&victim, &sock_path).unwrap();
    let w_sym = ConsumerWakeup::new(&mmap_path, feature_flags::HAS_UDS_DOORBELL, Some(20));
    assert!(!w_sym.has_uds_socket());
    assert!(std::fs::symlink_metadata(&sock_path).is_ok());
    std::fs::remove_file(&sock_path).unwrap();

    // 3. Normal bind sets 0o660 and rotation Drop does NOT unlink the newer worker's socket!
    let w1 = ConsumerWakeup::new(&mmap_path, feature_flags::HAS_UDS_DOORBELL, Some(20));
    assert!(w1.has_uds_socket());
    let mode = std::fs::symlink_metadata(&sock_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o660);

    let w2 = ConsumerWakeup::new(&mmap_path, feature_flags::HAS_UDS_DOORBELL, Some(20));
    assert!(w2.has_uds_socket());
    // Dropping old w1 MUST NOT unlink w2's newer socket inode!
    drop(w1);
    assert!(std::fs::symlink_metadata(&sock_path).is_ok());

    // 4. Flood 16 1-byte datagrams into UDS doorbell; one `wait()` drains them all so the next
    //    `wait()` actually sleeps for timeout instead of spinning on leftover datagrams!
    let mut cfg = FileConfig::minimal_conformance();
    cfg.feature_flags = feature_flags::HAS_UDS_DOORBELL; // UDS-only mode (no futex)
    let writer = MmapWriter::create(&mmap_path, cfg).unwrap();
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&mmap_path)
        .unwrap();
    let shm = ShmMapping::map_mut_range(&f, 0, FILE_HEADER_SIZE).unwrap();
    let sender = UnixDatagram::unbound().unwrap();
    for _ in 0..16 {
        let _ = sender.send_to(&[1u8], &sock_path);
    }
    w2.wait(&shm, || false);
    // Second wait with no new datagrams should block for ~timeout (20ms), proving queue was drained!
    let t0 = std::time::Instant::now();
    w2.wait(&shm, || false);
    assert!(t0.elapsed() >= Duration::from_millis(12));

    let _prod = ProducerWakeup::new(&mmap_path, feature_flags::HAS_UDS_DOORBELL);
    drop(w2);
    assert!(std::fs::symlink_metadata(&sock_path).is_err());
    drop(writer);
}

#[test]
fn r17_salvage_staging_checks_frame_flags_and_checked_align_up() {
    // 1. Checked align_up overflow safety
    assert_eq!(checked_align_up(usize::MAX, 8), None);
    assert_eq!(checked_align_up(usize::MAX - 6, 8), None);
    assert_eq!(checked_align_up(0, 8), Some(0));
    assert_eq!(checked_align_up(9, 8), Some(16));
    assert_eq!(checked_align_up_u64(u64::MAX, 8), None);
    assert_eq!(checked_align_up_u64(u64::MAX - 6, 8), None);
    assert_eq!(checked_align_up_u64(65, 64), Some(128));

    // 2. salvage_staging rejects non-zero frame_flags
    let dir = tempdir().unwrap();
    let path = dir.path().join("r17_staging_flags.otlp");
    let writer = MmapWriter::create(&path, spsc_test_config(true)).unwrap();
    let lease = writer.lease_spsc_shard(SignalKind::Metrics).unwrap();

    // Craft framed bytes with non-zero frame_flags = 0x0001
    let mut bad_frame = [0u8; 16];
    bad_frame[0..4].copy_from_slice(&16i32.to_le_bytes());
    bad_frame[4] = CodecId::ColumnarSoa as u8;
    bad_frame[5] = SignalKind::Metrics as u8;
    bad_frame[6..8].copy_from_slice(&1u16.to_le_bytes()); // non-zero flags!
    assert!(lease.write_staging_snapshot(&bad_frame));
    drop(lease);
    writer.close();

    let mut reader = MmapReader::open(&path).unwrap();
    let err = reader.salvage_staged_blocks(|_, _, _| {}).unwrap_err();
    assert_eq!(err, ProtocolError::UnknownFlags(1));
    // Verify LANE_DIR_OFFSET constant sanity
    assert_eq!(LANE_DIR_OFFSET, 256);
}

#[cfg(unix)]
#[test]
fn r04_sigbus_quarantine_guard_survives_ftruncate_and_isolates_sibling() {
    otlp_mmap_core::shm::install_sigbus_guard().expect("install_sigbus_guard must succeed");
    assert!(otlp_mmap_core::shm::is_sigbus_guard_installed());

    let dir = tempdir().unwrap();
    let victim_path = dir.path().join("victim.otlp");
    let healthy_path = dir.path().join("healthy.otlp");

    let victim_writer =
        MmapWriter::create(&victim_path, FileConfig::minimal_conformance()).unwrap();
    let healthy_writer =
        MmapWriter::create(&healthy_path, FileConfig::minimal_conformance()).unwrap();

    victim_writer
        .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, b"before-trunc")
        .unwrap();
    healthy_writer
        .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, b"healthy-1")
        .unwrap();

    let mut victim_reader = MmapReader::open(&victim_path).unwrap();
    let mut healthy_reader = MmapReader::open(&healthy_path).unwrap();

    // Malicious producer shrinks its own file to 0 bytes while collector holds active mmap!
    let evil_fd = OpenOptions::new().write(true).open(&victim_path).unwrap();
    evil_fd.set_len(0).unwrap();
    drop(evil_fd);

    // Touching the truncated mapping triggers SIGBUS -> MAP_FIXED|MAP_ANONYMOUS replacement
    // and cleanly returns Err(ProtocolError::MappingTruncated) instead of crashing the process!
    let err = victim_reader
        .drain_all_lanes(16, 4096, |_, _, _| {})
        .unwrap_err();
    assert_eq!(err, ProtocolError::MappingTruncated);
    assert!(victim_reader.is_poisoned());
    drop(victim_reader);
    drop(victim_writer);

    // Sibling healthy file continues draining 100% uninterrupted!
    healthy_writer
        .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, b"healthy-2")
        .unwrap();
    let mut payloads = Vec::new();
    healthy_reader
        .drain_all_lanes(16, 4096, |_, _, p| payloads.push(p.to_vec()))
        .unwrap();
    assert!(!healthy_reader.is_poisoned());
    assert_eq!(payloads, vec![b"healthy-1".to_vec(), b"healthy-2".to_vec()]);
}

#[cfg(unix)]
#[test]
fn r04_sigbus_guard_concurrent_register_unregister_and_fault_stress() {
    use otlp_mmap_core::shm::{SIGBUS_GUARD_MAX_SLOTS, ShmReadOnlyMapping};
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    // Guard table must comfortably exceed collector MAX_SAFE_ACTIVE_FILES (1024) * 3 mappings.
    const { assert!(SIGBUS_GUARD_MAX_SLOTS >= 4096) };

    // Concurrent idempotent install via std::sync::Once.
    let installers: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(|| {
                otlp_mmap_core::shm::install_sigbus_guard().expect("install must succeed");
                assert!(otlp_mmap_core::shm::is_sigbus_guard_installed());
            })
        })
        .collect();
    for h in installers {
        h.join().unwrap();
    }

    let dir = tempdir().unwrap();

    // Long-lived healthy mapping that must NEVER be poisoned or clobbered during slot churn + faults.
    let healthy_path = dir.path().join("healthy_stress.bin");
    let healthy_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&healthy_path)
        .unwrap();
    healthy_file.set_len(8192).unwrap();
    let healthy_map = ShmMapping::map_mut_range(&healthy_file, 0, 8192).unwrap();
    healthy_map.write_u64_le(0, 0xCAFE_BABE_DEAD_BEEF);
    healthy_map.write_u64_le(4096, 0x1234_5678_9ABC_DEF0);

    let stop = Arc::new(AtomicBool::new(false));
    let mut churn_handles = Vec::new();

    // 4 churn threads rapidly registering/unregistering mappings (recycling guard slots & bumping generations).
    for tid in 0..4usize {
        let stop_flag = Arc::clone(&stop);
        let churn_path = dir.path().join(format!("churn_{tid}.bin"));
        let churn_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&churn_path)
            .unwrap();
        churn_file.set_len(8192).unwrap();
        churn_handles.push(std::thread::spawn(move || {
            let mut iters = 0usize;
            while !stop_flag.load(Ordering::Relaxed) || iters < 64 {
                let m1 = ShmMapping::map_mut_range(&churn_file, 0, 4096).unwrap();
                let m2 = ShmReadOnlyMapping::map_range(&churn_file, 4096, 4096).unwrap();
                assert!(!m1.is_poisoned());
                assert!(!m2.is_poisoned());
                let _ = m1.try_read_u64_le(0).unwrap();
                let mut buf = [0u8; 8];
                m2.copy_from_shm_relaxed(0, &mut buf).unwrap();
                drop(m2);
                drop(m1);
                iters += 1;
            }
        }));
    }

    // 2 faulting threads repeatedly map, truncate to 0, and trigger SIGBUS while churn threads run.
    let mut fault_handles = Vec::new();
    for tid in 0..2usize {
        let dir_path = dir.path().to_path_buf();
        fault_handles.push(std::thread::spawn(move || {
            for round in 0..16usize {
                let p = dir_path.join(format!("fault_{tid}_{round}.bin"));
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&p)
                    .unwrap();
                f.set_len(8192).unwrap();
                let map = ShmMapping::map_mut_range(&f, 0, 8192).unwrap();
                // Write a sentinel to fault in the page first, then truncate to 0.
                map.write_u64_le(4096, 0xABCD_EF01_2345_6789);
                f.set_len(0).unwrap();

                // Accessing page 1 triggers SIGBUS; guard replaces VMA with anonymous zero pages.
                let val = map.try_read_u64_le(4096).unwrap();
                assert_eq!(val, 0, "poisoned mapping must read as demand-paged zeros");
                assert!(map.is_poisoned(), "faulted mapping must be marked poisoned");
                drop(map);
                let _ = std::fs::remove_file(&p);
            }
        }));
    }

    for h in fault_handles {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    for h in churn_handles {
        h.join().unwrap();
    }

    // Healthy sibling mapping must be completely untouched and unpoisoned.
    assert!(!healthy_map.is_poisoned());
    assert_eq!(
        healthy_map.try_read_u64_le(0).unwrap(),
        0xCAFE_BABE_DEAD_BEEF
    );
    assert_eq!(
        healthy_map.try_read_u64_le(4096).unwrap(),
        0x1234_5678_9ABC_DEF0
    );
}

#[test]
fn shm_mapping_rejects_unaligned_offset_and_ring_handles_u64_wrap_and_atomic_writes() {
    use otlp_mmap_core::error::RingWriteError;
    use otlp_mmap_core::ring::{MpscProducer, SpscProducer};
    use otlp_mmap_core::shm::ShmReadOnlyMapping;
    use std::sync::Arc;

    let dir = tempdir().unwrap();

    // 1. Non-page-aligned offset MUST be rejected by both ShmMapping and ShmReadOnlyMapping.
    let raw_path = dir.path().join("page_align.bin");
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&raw_path)
        .unwrap();
    f.set_len(16384).unwrap();
    for bad_off in [1u64, 4, 8, 64, 512, 4095] {
        let err_rw = ShmMapping::map_mut_range(&f, bad_off, 4096)
            .err()
            .expect("must reject unaligned offset");
        assert_eq!(err_rw.kind(), std::io::ErrorKind::InvalidInput);
        let err_ro = ShmReadOnlyMapping::map_range(&f, bad_off, 4096)
            .err()
            .expect("must reject unaligned offset");
        assert_eq!(err_ro.kind(), std::io::ErrorKind::InvalidInput);
    }

    // 2. Concurrent `&ShmMapping` writes, zeros, and reads across all alignments (data-race free).
    let shm = Arc::new(ShmMapping::map_mut_range(&f, 0, 8192).unwrap());
    let pattern: Vec<u8> = (0u8..96).collect();
    for off_delta in 0..16usize {
        for len in [0usize, 1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64] {
            shm.try_write_bytes(128 + off_delta, &pattern[..len])
                .unwrap();
            let mut got = vec![0xEEu8; len];
            shm.copy_from_shm_relaxed(128 + off_delta, &mut got)
                .unwrap();
            assert_eq!(&got[..], &pattern[..len]);
            shm.try_zero_bytes(128 + off_delta, len).unwrap();
            shm.copy_from_shm_relaxed(128 + off_delta, &mut got)
                .unwrap();
            assert!(got.iter().all(|&b| b == 0));
        }
    }
    assert!(shm.try_write_bytes(8190, &[1, 2, 3, 4]).is_err());
    assert!(shm.try_write_bytes(usize::MAX, &[1]).is_err());

    let s1 = Arc::clone(&shm);
    let s2 = Arc::clone(&shm);
    let t1 = std::thread::spawn(move || {
        for i in 0..200u8 {
            s1.write_bytes(256, &[i; 64]);
            s1.write_u8(255, i);
        }
    });
    let t2 = std::thread::spawn(move || {
        let mut buf = [0u8; 64];
        for _ in 0..200 {
            s2.try_zero_bytes(256, 64).unwrap();
            s2.copy_from_shm_relaxed(256, &mut buf).unwrap();
        }
    });
    t1.join().unwrap();
    t2.join().unwrap();

    // 3. Producer u64::MAX wraparound & unaligned tail safety (no panic, no silent wraparound).
    let ring_path = dir.path().join("u64_wrap_producer.otlp");
    let writer = MmapWriter::create(&ring_path, spsc_test_config(false)).unwrap();
    let rf = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&ring_path)
        .unwrap();
    let ring_shm = ShmMapping::map_mut_range(&rf, 0, writer.header().dict_offset as usize).unwrap();
    let spsc_off = writer.lanes()[0].spsc_base_offset as usize;
    let mpsc_off = writer.lanes()[0].mpsc_offset as usize;
    let cap = writer.lanes()[0].mpsc_capacity;
    let mfs = writer.lanes()[0].max_frame_size;

    // Near u64::MAX (8-byte aligned): checked_add must return Full, not panic or wrap.
    let near_max = u64::MAX - 7;
    ring_shm
        .atomic_u64(spsc_off)
        .store(near_max, Ordering::Release);
    ring_shm
        .atomic_u64(spsc_off + 64)
        .store(near_max, Ordering::Release);
    let mut spsc_prod = SpscProducer::attach(&ring_shm, spsc_off, cap, mfs, false);
    assert!(!spsc_prod.has_space_for(&ring_shm, 16));
    assert_eq!(
        spsc_prod
            .try_write(
                &ring_shm,
                CodecId::CompactBinary,
                SignalKind::Metrics,
                b"hi"
            )
            .unwrap_err(),
        RingWriteError::Full
    );

    ring_shm
        .atomic_u64(mpsc_off + 64)
        .store(near_max, Ordering::Release);
    ring_shm
        .atomic_u64(mpsc_off + 128)
        .store(near_max, Ordering::Release);
    let mut mpsc_prod = MpscProducer::attach(&ring_shm, mpsc_off, cap, mfs);
    assert!(!mpsc_prod.has_space_for(&ring_shm, 16));
    assert_eq!(
        mpsc_prod
            .try_write(
                &ring_shm,
                CodecId::CompactBinary,
                SignalKind::Metrics,
                b"hi"
            )
            .unwrap_err(),
        RingWriteError::Full
    );

    // Unaligned tail (tail = 4) must also return Full rather than panicking or writing OOB.
    ring_shm
        .atomic_u64(mpsc_off + 64)
        .store(0, Ordering::Release);
    ring_shm
        .atomic_u64(mpsc_off + 128)
        .store(4, Ordering::Release);
    assert!(!mpsc_prod.has_space_for(&ring_shm, 16));
    assert_eq!(
        mpsc_prod
            .try_write(
                &ring_shm,
                CodecId::CompactBinary,
                SignalKind::Metrics,
                b"hi"
            )
            .unwrap_err(),
        RingWriteError::Full
    );
    drop(writer);
}
