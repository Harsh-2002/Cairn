//! Gate tests for the local blob store: durable round-trips, compression fidelity and ETag
//! invariance, range reads against compressed blobs, the incompressibility heuristic, the size
//! ceiling, multipart assembly, path safety, and bounded reconciliation.

use bytes::Bytes;
use cairn_blob::LocalBlobStore;
use cairn_types::bucket::{CompressionAlgorithm, CompressionPolicy};
use cairn_types::testing::SetReconcileOracle;
use cairn_types::testing::{FixtureBlobStore, fixture_storage_cleanup};
use cairn_types::*;

fn body(data: Vec<u8>) -> BodyStream {
    Box::pin(futures_util::stream::once(
        async move { Ok(Bytes::from(data)) },
    ))
}

/// A body delivered in several chunks, to exercise the streaming/compression boundary logic.
fn chunked_body(data: Vec<u8>, chunk: usize) -> BodyStream {
    let chunks: Vec<Bytes> = data
        .chunks(chunk.max(1))
        .map(Bytes::copy_from_slice)
        .collect();
    Box::pin(futures_util::stream::iter(chunks.into_iter().map(Ok)))
}

fn opts(compression: Option<CompressionPolicy>, content_type: &str) -> StageOptions {
    StageOptions {
        compression,
        size_ceiling: 100 * 1024 * 1024,
        content_type: content_type.to_owned(),
        ..StageOptions::default()
    }
}

#[tokio::test]
async fn encoded_stream_reuses_the_probed_descriptor_after_path_replacement() {
    use aes_gcm::KeyInit;
    use futures_util::StreamExt;
    for encrypted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap();
        let bucket = BucketName::parse("prepared-reader").unwrap();
        let key = aes_gcm::Aes256Gcm::generate_key(&mut aes_gcm::aead::OsRng);
        let cipher = if encrypted {
            BlobCipher::AuthenticatedV3(SecretKey32::from_slice(&key).unwrap())
        } else {
            BlobCipher::KnownPlaintext
        };
        let options = StageOptions {
            encryption: cipher.dek(),
            ..opts(Some(CompressionPolicy::default()), "text/plain")
        };
        let original = vec![b'a'; 8193];
        let staged = store
            .stage_fixture(&bucket, body(original.clone()), options.clone())
            .await
            .unwrap();
        let mut handle = store
            .open_raw(
                &staged.storage_path,
                None,
                cipher,
                &staged.compression,
                staged.size_logical,
            )
            .await
            .unwrap();
        assert!(handle.zero_copy.is_none());
        // Give the replacement its own DEK; even the test must not reuse block nonces for a new
        // encrypted write. An old reopen would read the replacement or fail authentication.
        let replacement_key = aes_gcm::Aes256Gcm::generate_key(&mut aes_gcm::aead::OsRng);
        let replacement = store
            .stage_fixture(
                &bucket,
                body(vec![b'b'; original.len()]),
                StageOptions {
                    encryption: encrypted
                        .then(|| SecretKey32::from_slice(&replacement_key).unwrap()),
                    ..options
                },
            )
            .await
            .unwrap();
        tokio::fs::rename(
            dir.path().join(replacement.storage_path.as_str()),
            dir.path().join(staged.storage_path.as_str()),
        )
        .await
        .unwrap();
        let mut received = Vec::new();
        while let Some(chunk) = handle.body.next().await {
            received.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(received, original);
    }
}

#[tokio::test]
async fn raw_stream_reuses_the_probed_descriptor_after_path_replacement() {
    use futures_util::StreamExt;
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("raw-anchored-read").unwrap();
    // Larger than the small-object cutoff, so the probe hands the descriptor to the streamed path.
    // 1 MiB + 3 spans 16 full `READ_CHUNK` frames plus a 3-byte tail, so this also pins the raw
    // stream's per-chunk ownership transfer: every byte must survive the chunked framing exactly,
    // including the short final frame.
    let original: Vec<u8> = (0..1024 * 1024 + 3).map(|i| (i % 251) as u8).collect();
    let staged = store
        .stage_fixture(&bucket, body(original.clone()), opts(None, "text/plain"))
        .await
        .unwrap();
    let mut handle = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap();
    assert!(
        handle.zero_copy.is_some(),
        "an uncompressed large object carries the descriptor hint"
    );
    let replacement = store
        .stage_fixture(
            &bucket,
            body(vec![b'b'; original.len()]),
            opts(None, "text/plain"),
        )
        .await
        .unwrap();
    tokio::fs::rename(
        dir.path().join(replacement.storage_path.as_str()),
        dir.path().join(staged.storage_path.as_str()),
    )
    .await
    .unwrap();
    let mut received = Vec::new();
    let mut frames = 0usize;
    while let Some(chunk) = handle.body.next().await {
        let chunk = chunk.unwrap();
        assert!(!chunk.is_empty(), "the stream must not emit empty frames");
        assert!(
            chunk.len() <= 64 * 1024,
            "frame {} is {} bytes; the 64-KiB chunk size bounds allocator faults",
            frames,
            chunk.len()
        );
        frames += 1;
        received.extend_from_slice(&chunk);
    }
    assert_eq!(frames, 17, "1 MiB + 3 is 16 full chunks plus a 3-byte tail");
    assert_eq!(
        received, original,
        "the stream must serve the descriptor the probe validated, not reopen the replaced path"
    );
}

#[tokio::test]
async fn raw_read_memory_bound_includes_an_enlarged_small_object_cutoff() {
    use futures_util::StreamExt;
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_small_read_max(2 * 1024 * 1024);
    let len = 1024 * 1024 + 17;
    let bound = store
        .read_memory_bound(&CompressionDescriptor::Uncompressed, false, len)
        .unwrap();
    assert!(bound.buffer_bytes >= len);
    assert!(bound.max_frame_bytes >= len);
    let staged = store
        .stage_fixture(
            &BucketName::parse("read-bound").unwrap(),
            body(vec![7; len as usize]),
            StageOptions::default(),
        )
        .await
        .unwrap();
    let mut handle = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            len,
        )
        .await
        .unwrap();
    let frame = handle.body.next().await.unwrap().unwrap();
    assert_eq!(frame.len() as u64, len);
    assert!(frame.len() as u64 <= bound.max_frame_bytes);
}

#[tokio::test]
async fn encoded_preflight_rejects_before_staging_or_polling_body() {
    use aes_gcm::KeyInit;
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    // Replace the empty staging tree with a regular file, so physical creation must fail before
    // any huge preallocation even when directory preparation would recreate a missing tree.
    tokio::fs::remove_dir_all(dir.path().join(".staging"))
        .await
        .unwrap();
    std::fs::write(dir.path().join(".staging"), b"blocked directory").unwrap();
    let bucket = BucketName::parse("preflight").unwrap();
    let max_blocks = (64_u64 * 1024 * 1024) / 9;
    for (encrypted, content_type, block_size) in [
        (false, "text/plain", 256 * 1024),
        (true, "application/zip", 64 * 1024),
    ] {
        let dek = aes_gcm::Aes256Gcm::generate_key(&mut aes_gcm::aead::OsRng);
        let options = StageOptions {
            compression: Some(CompressionPolicy::default()),
            encryption: encrypted.then(|| SecretKey32::from_slice(&dek).unwrap()),
            content_type: content_type.into(),
            content_length: Some(max_blocks * block_size + 1),
            size_ceiling: u64::MAX,
            ..StageOptions::default()
        };
        let unread_body: BodyStream = Box::pin(futures_util::stream::poll_fn(|_| {
            panic!("preflight must not poll the body")
        }));
        assert!(matches!(
            store.stage_fixture(&bucket, unread_body, options).await,
            Err(BlobError::SizeExceeded)
        ));
    }
    // A precompressed plaintext object uses raw storage, so the CRNB limit must not reject it.
    // The blocked staging directory stops it before preallocation or body polling.
    let raw_options = StageOptions {
        compression: Some(CompressionPolicy::default()),
        content_type: "application/zip".into(),
        content_length: Some(max_blocks * 256 * 1024 + 1),
        size_ceiling: u64::MAX,
        ..StageOptions::default()
    };
    assert!(matches!(
        store
            .stage_fixture(&bucket, body(Vec::new()), raw_options)
            .await,
        Err(BlobError::Io(_))
    ));
    assert!(!dir.path().join(bucket.as_str()).exists());
}

#[tokio::test]
async fn assembly_format_limit_and_overflow_leave_parts_retryable() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("bounded-assembly").unwrap();
    let upload = UploadId::generate();
    let part = store
        .stage_part_fixture(
            &upload,
            1,
            "format-limit",
            body(b"keep me".to_vec()),
            ChecksumSet::none(),
            1024,
            None,
        )
        .await
        .unwrap();
    let actual = PartRef {
        part_number: 1,
        storage_path: part.storage_path.clone(),
        size: part.size,
        cipher: BlobCipher::KnownPlaintext,
    };
    // No enormous file is needed: preflight must reject the trusted total before opening parts.
    let over_format = PartRef {
        size: (64_u64 * 1024 * 1024 / 9) * 256 * 1024 + 1,
        ..actual.clone()
    };
    let overflow = PartRef {
        size: u64::MAX,
        ..actual.clone()
    };
    let options = StageOptions {
        compression: Some(CompressionPolicy::default()),
        size_ceiling: u64::MAX,
        content_type: "text/plain".into(),
        ..StageOptions::default()
    };
    for parts in [vec![over_format], vec![overflow, actual.clone()]] {
        assert!(matches!(
            store
                .assemble_fixture(&bucket, &parts, options.clone())
                .await,
            Err(BlobError::SizeExceeded)
        ));
        assert!(store.probe(&part.storage_path).await.is_ok());
        assert!(!dir.path().join(bucket.as_str()).exists());
    }
    let completed = store
        .assemble_fixture(&bucket, &[actual], options)
        .await
        .unwrap();
    assert_eq!(
        read_all(
            &store,
            &completed.storage_path,
            None,
            &completed.compression,
            completed.size_logical
        )
        .await,
        b"keep me"
    );
}

/// Stage options that compress *and* encrypt under the given DEK (SSE-S3 over the block format).
fn opts_encrypted(
    compression: Option<CompressionPolicy>,
    content_type: &str,
    dek: [u8; 32],
) -> StageOptions {
    StageOptions {
        compression,
        size_ceiling: 100 * 1024 * 1024,
        content_type: content_type.to_owned(),
        encryption: Some(dek.into()),
        ..StageOptions::default()
    }
}

async fn read_all(
    store: &LocalBlobStore,
    path: &StoragePath,
    range: Option<ByteRange>,
    compression: &CompressionDescriptor,
    expected_logical_len: u64,
) -> Vec<u8> {
    use futures_util::StreamExt;
    let handle = store
        .open_raw(
            path,
            range,
            BlobCipher::KnownPlaintext,
            compression,
            expected_logical_len,
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    let mut body = handle.body;
    while let Some(c) = body.next().await {
        out.extend_from_slice(&c.unwrap());
    }
    out
}

#[tokio::test]
async fn uncompressed_roundtrip_and_etag() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let staged = store
        .stage_fixture(&b, body(b"hello world".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    assert_eq!(staged.etag.as_str(), "5eb63bbbe01eeed093cb22bb8f5acdc3"); // md5("hello world")
    assert_eq!(staged.size_logical, 11);
    assert!(matches!(
        staged.compression,
        CompressionDescriptor::Uncompressed
    ));
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical,
        )
        .await,
        b"hello world"
    );
    // A small uncompressed object is served inline by the small-object fast path (read whole in the
    // single probe open, no second open and no streaming channel), so it exposes NO zero-copy hint —
    // and its body still reads back byte-exact (verified above via `read_all`).
    let handle = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap();
    assert!(
        handle.zero_copy.is_none(),
        "a below-floor object takes the small-object fast path, not the zero-copy path"
    );

    // A larger uncompressed object (above the small-read floor) still exposes the zero-copy hint and
    // reads back byte-exact.
    let big = vec![7u8; 300 * 1024];
    let staged_big = store
        .stage_fixture(
            &b,
            body(big.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(
        read_all(
            &store,
            &staged_big.storage_path,
            None,
            &staged_big.compression,
            staged_big.size_logical,
        )
        .await,
        big
    );
    let handle_big = store
        .open_raw(
            &staged_big.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged_big.compression,
            staged_big.size_logical,
        )
        .await
        .unwrap();
    assert!(
        handle_big.zero_copy.is_some(),
        "an above-floor uncompressed object still exposes the zero-copy hint"
    );
}

/// Ranged reads served by the small-object fast path (the `Bytes::slice` of the whole-file buffer)
/// must return exactly the same bytes and `Content-Range` as the streamed path — including the edge
/// cases the slice arithmetic can get wrong: a range flush to EOF, a length clamped past the end, a
/// zero-length range, and a range whose offset sits at the very end.
#[tokio::test]
async fn small_object_fast_path_ranged_reads_are_exact() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    // A distinct byte pattern so a mis-sliced range would produce visibly wrong bytes.
    let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let staged = store
        .stage_fixture(
            &b,
            body(data.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();

    // The whole read is byte-exact and offers no zero-copy hint (fast path, not sendfile).
    let full = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap();
    assert!(full.zero_copy.is_none());
    assert!(full.content_range.is_none());

    // (offset, requested length, expected served length): mid-object, flush-to-EOF, over-long length
    // clamped to the remaining bytes, a single byte at the very end, and a zero-length range.
    let cases = [
        (100u64, 200u64, 200u64),
        (4000, 96, 96),     // exactly to EOF
        (4000, 10_000, 96), // length clamped to what remains
        (4095, 1, 1),       // last byte
        (500, 0, 0),        // empty range
    ];
    for (offset, length, want_len) in cases {
        let range = ByteRange { offset, length };
        let got = read_all(
            &store,
            &staged.storage_path,
            Some(range),
            &staged.compression,
            staged.size_logical,
        )
        .await;
        assert_eq!(
            got,
            &data[offset as usize..(offset + want_len) as usize],
            "fast-path range offset={offset} length={length} returned wrong bytes"
        );
        let cr = store
            .open_raw(
                &staged.storage_path,
                Some(range),
                BlobCipher::KnownPlaintext,
                &staged.compression,
                staged.size_logical,
            )
            .await
            .unwrap()
            .content_range
            .expect("a ranged read reports a Content-Range");
        assert_eq!(cr.start, offset);
        assert_eq!(cr.total, data.len() as u64);
        // `end` is inclusive and never precedes `start` (an empty range collapses to start..start).
        assert_eq!(cr.end, offset + want_len.saturating_sub(1));
    }
}

#[tokio::test]
async fn uncompressed_blob_ending_in_crnb_magic_is_not_misdetected() {
    // Audit #18: an uncompressed object whose trailing bytes collide with the 34-byte CRNB
    // block-container trailer magic must NOT be misread as a compressed container — the stored
    // descriptor is authoritative, not a trailer sniff.
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    // Plant "CRNB" exactly at offset len-34, where the trailer magic would sit — the worst case.
    let mut data = vec![0u8; 64];
    let pos = data.len() - 34;
    data[pos..pos + 4].copy_from_slice(b"CRNB");
    let staged = store
        .stage_fixture(
            &b,
            body(data.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert!(matches!(
        staged.compression,
        CompressionDescriptor::Uncompressed
    ));
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical,
        )
        .await,
        data,
        "an uncompressed blob colliding with the CRNB trailer must read back intact"
    );
}

#[tokio::test]
async fn preallocated_write_roundtrips_and_size_is_exact() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();

    // A >1 MiB object so the preallocation/fadvise fast path runs (ARCH 7.5). The blob must
    // round-trip byte-identically and report its exact size — preallocation must never pad it.
    let data: Vec<u8> = (0..2 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let opts = StageOptions {
        size_ceiling: 100 * 1024 * 1024,
        content_length: Some(data.len() as u64),
        ..StageOptions::default()
    };
    let staged = store
        .stage_fixture(&b, chunked_body(data.clone(), 64 * 1024), opts)
        .await
        .unwrap();
    assert_eq!(
        staged.size_logical,
        data.len() as u64,
        "preallocation must not change the logical size"
    );
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical,
        )
        .await,
        data,
        "byte-identical round-trip through the preallocated path"
    );

    // KEEP_SIZE safety: an OVER-declared content length (e.g. a client that sends a larger
    // Content-Length than the body) must leave the stored blob exactly the bytes written — the
    // reserved-but-unused blocks must not appear as zero padding.
    let short = b"short body".to_vec();
    let opts2 = StageOptions {
        size_ceiling: 100 * 1024 * 1024,
        content_length: Some(8 * 1024 * 1024),
        ..StageOptions::default()
    };
    let staged2 = store
        .stage_fixture(&b, body(short.clone()), opts2)
        .await
        .unwrap();
    assert_eq!(
        staged2.size_logical,
        short.len() as u64,
        "an over-declared content length must not pad the blob"
    );
    assert_eq!(
        read_all(
            &store,
            &staged2.storage_path,
            None,
            &staged2.compression,
            staged2.size_logical,
        )
        .await,
        short
    );
}

#[tokio::test]
async fn compression_is_transparent_and_etag_invariant() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = b"the quick brown fox "
        .iter()
        .copied()
        .cycle()
        .take(10_000)
        .collect();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 1024,
    };

    let plain = store
        .stage_fixture(&b, body(data.clone()), opts(None, "text/plain"))
        .await
        .unwrap();
    let comp = store
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 333),
            opts(Some(policy), "text/plain"),
        )
        .await
        .unwrap();

    // ETag is the plaintext MD5 either way (ARCH 10.2).
    assert_eq!(plain.etag.as_str(), comp.etag.as_str());
    assert!(matches!(
        comp.compression,
        CompressionDescriptor::Compressed { .. }
    ));
    // Compressible data shrinks on disk.
    assert!(comp.size_physical < comp.size_logical);
    assert_eq!(comp.size_logical, data.len() as u64);

    // Full read is transparent.
    assert_eq!(
        read_all(
            &store,
            &comp.storage_path,
            None,
            &comp.compression,
            comp.size_logical,
        )
        .await,
        data
    );
    // A range starting mid-block near the end (the case block compression exists for).
    let range = ByteRange {
        offset: 5000,
        length: 1234,
    };
    assert_eq!(
        read_all(
            &store,
            &comp.storage_path,
            Some(range),
            &comp.compression,
            comp.size_logical,
        )
        .await,
        &data[5000..6234]
    );
    // A compressed read offers no zero-copy hint.
    assert!(
        store
            .open_raw(
                &comp.storage_path,
                Some(range),
                BlobCipher::KnownPlaintext,
                &comp.compression,
                comp.size_logical,
            )
            .await
            .unwrap()
            .zero_copy
            .is_none()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preallocated_containers_release_tail_blocks_and_preserve_full_content() {
    use futures_util::StreamExt;
    use std::os::unix::fs::MetadataExt;

    for algorithm in [
        CompressionAlgorithm::None,
        CompressionAlgorithm::Zstd,
        CompressionAlgorithm::Lz4,
    ] {
        for encrypted in [false, true] {
            for multipart in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let store =
                    LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                        .await
                        .unwrap();
                let bucket = BucketName::parse("allocation").unwrap();
                let data = vec![b'Q'; 2 * 1024 * 1024 + 17];
                let options = StageOptions {
                    content_length: Some(data.len() as u64),
                    encryption: encrypted.then(|| [71; 32].into()),
                    ..opts(
                        Some(CompressionPolicy {
                            algorithm,
                            block_size: 256 * 1024,
                        }),
                        "text/plain",
                    )
                };
                let staged = if multipart {
                    let upload = UploadId::generate();
                    let mut parts = Vec::new();
                    for (index, bytes) in data.chunks(1024 * 1024).enumerate() {
                        let number = u16::try_from(index + 1).unwrap();
                        let part = store
                            .stage_part_fixture(
                                &upload,
                                number,
                                "allocation-part",
                                body(bytes.to_vec()),
                                ChecksumSet::none(),
                                10 * 1024 * 1024,
                                None,
                            )
                            .await
                            .unwrap();
                        parts.push(part_ref(number, &part, None));
                    }
                    store.assemble_fixture(&bucket, &parts, options).await
                } else {
                    store
                        .stage_fixture(&bucket, chunked_body(data.clone(), 65537), options)
                        .await
                }
                .unwrap();
                let metadata =
                    std::fs::metadata(dir.path().join(staged.storage_path.as_str())).unwrap();
                assert_eq!(metadata.len(), staged.size_physical);
                assert_eq!(staged.size_logical, data.len() as u64);
                assert_eq!(
                    staged.internal_blake3,
                    blake3::hash(&data).to_hex().to_string()
                );
                assert_eq!(staged.internal_sha256, None);
                if algorithm != CompressionAlgorithm::None {
                    assert!(metadata.len() < data.len() as u64 / 4);
                    assert!(
                        metadata.blocks() * 512 < data.len() as u64 / 2,
                        "{algorithm:?}, encrypted={encrypted}, multipart={multipart}: tail blocks retained"
                    );
                } else if encrypted {
                    assert!(metadata.len() > data.len() as u64);
                }
                let cipher = if encrypted {
                    BlobCipher::AuthenticatedV3([71; 32].into())
                } else {
                    BlobCipher::KnownPlaintext
                };
                let mut handle = store
                    .open_raw(
                        &staged.storage_path,
                        None,
                        cipher,
                        &staged.compression,
                        staged.size_logical,
                    )
                    .await
                    .unwrap();
                let mut received = Vec::new();
                while let Some(chunk) = handle.body.next().await {
                    received.extend_from_slice(&chunk.unwrap());
                }
                assert_eq!(received, data);
            }
        }
    }
}

async fn read_all_dek(
    store: &LocalBlobStore,
    path: &StoragePath,
    range: Option<ByteRange>,
    dek: Option<[u8; 32]>,
    compression: &CompressionDescriptor,
    expected_logical_len: u64,
) -> Result<Vec<u8>, cairn_types::error::BlobError> {
    use futures_util::StreamExt;
    let handle = store
        .open_raw(
            path,
            range,
            match dek {
                Some(dek) => BlobCipher::AuthenticatedV3(dek.into()),
                None => BlobCipher::KnownPlaintext,
            },
            compression,
            expected_logical_len,
        )
        .await?;
    let mut out = Vec::new();
    let mut body = handle.body;
    while let Some(c) = body.next().await {
        out.extend_from_slice(&c?);
    }
    Ok(out)
}

/// SSE-S3 over the real store: an encrypted+compressed object round-trips when read back with the
/// same DEK, its ETag equals the plaintext MD5 (encryption is transparent to the ETag), and a
/// ranged read of the encrypted blob returns the matching plaintext slice.
#[tokio::test]
async fn encrypted_roundtrip_etag_invariant_and_ranged() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = b"the quick brown fox "
        .iter()
        .copied()
        .cycle()
        .take(10_000)
        .collect();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 1024,
    };
    let dek = [0x11u8; 32];

    // The same plaintext, staged plain and staged encrypted, must share the plaintext-MD5 ETag.
    let plain = store
        .stage_fixture(&b, body(data.clone()), opts(None, "text/plain"))
        .await
        .unwrap();
    let enc = store
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 333),
            opts_encrypted(Some(policy), "text/plain", dek),
        )
        .await
        .unwrap();
    assert_eq!(
        plain.etag.as_str(),
        enc.etag.as_str(),
        "ETag is plaintext MD5"
    );
    assert_eq!(enc.size_logical, data.len() as u64);

    // Full read with the correct DEK returns the original bytes.
    assert_eq!(
        read_all_dek(
            &store,
            &enc.storage_path,
            None,
            Some(dek),
            &enc.compression,
            enc.size_logical,
        )
        .await
        .unwrap(),
        data
    );
    // A ranged read decrypts only the overlapping blocks.
    let range = ByteRange {
        offset: 5000,
        length: 1234,
    };
    assert_eq!(
        read_all_dek(
            &store,
            &enc.storage_path,
            Some(range),
            Some(dek),
            &enc.compression,
            enc.size_logical,
        )
        .await
        .unwrap(),
        &data[5000..6234]
    );
    // An encrypted blob never offers a zero-copy hint (the kernel cannot decrypt).
    assert!(
        store
            .open_raw(
                &enc.storage_path,
                None,
                BlobCipher::AuthenticatedV3(dek.into()),
                &enc.compression,
                enc.size_logical,
            )
            .await
            .unwrap()
            .zero_copy
            .is_none()
    );
}

/// The on-disk form of an encrypted blob is the CRNB **encrypted** variant, not merely a
/// transformed plaintext blob: the stored file's trailer version byte is `VERSION_ENCRYPTED`, a
/// DEK-less open through the store FAILS (the reader refuses an encrypted container without a key),
/// and the read handle offers NO zero-copy hint (so ciphertext can never reach the sendfile fast
/// path). This is stronger than "physical != logical" — a compressed *plaintext* blob also differs
/// from its logical bytes, so size/version framing alone would not prove encryption.
#[tokio::test]
async fn encrypted_blob_on_disk_is_encrypted_variant_and_no_zero_copy() {
    // The 34-byte CRNB trailer sits at the end of the file; the version byte is at trailer offset 4
    // and `3` marks the current authenticated-metadata encrypted variant (see
    // `cairn-blob/src/compress.rs`; legacy encrypted v2 remains readable).
    const TRAILER_LEN: usize = 34;
    const VERSION_ENCRYPTED: u8 = 3;

    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = b"encrypt me at rest "
        .iter()
        .copied()
        .cycle()
        .take(9_000)
        .collect();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 1024,
    };
    let dek = [0x5au8; 32];

    let enc = store
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 512),
            opts_encrypted(Some(policy), "text/plain", dek),
        )
        .await
        .unwrap();

    // (1) Opening with the correct DEK decrypts back to the exact plaintext.
    assert_eq!(
        read_all_dek(
            &store,
            &enc.storage_path,
            None,
            Some(dek),
            &enc.compression,
            enc.size_logical,
        )
        .await
        .unwrap(),
        data
    );

    // (2) The stored file on disk is the current CRNB encrypted variant (version byte == 3).
    let on_disk = dir.path().join(enc.storage_path.as_str());
    let raw = std::fs::read(&on_disk).unwrap();
    let trailer = &raw[raw.len() - TRAILER_LEN..];
    assert_eq!(&trailer[0..4], b"CRNB", "stored blob is a CRNB container");
    assert_eq!(
        trailer[4], VERSION_ENCRYPTED,
        "stored blob is the ENCRYPTED CRNB variant, not a compressed-plaintext one"
    );

    // (3) A DEK-less open FAILS — the reader refuses an encrypted container with no key rather than
    // handing back ciphertext or plaintext (fails closed).
    let no_dek = read_all_dek(
        &store,
        &enc.storage_path,
        None,
        None,
        &enc.compression,
        enc.size_logical,
    )
    .await;
    assert!(
        matches!(no_dek, Err(cairn_types::error::BlobError::Corruption(_))),
        "a DEK-less open of an encrypted blob must fail, got {no_dek:?}"
    );

    // (4) A legacy metadata declaration cannot downgrade the current v3 container.
    let wrong_format = store
        .open_raw(
            &enc.storage_path,
            None,
            BlobCipher::LegacyV2(dek.into()),
            &enc.compression,
            enc.size_logical,
        )
        .await;
    assert!(
        matches!(wrong_format, Err(BlobError::Corruption(_))),
        "a current v3 blob must not be accepted through the legacy-v2 declaration"
    );

    // (5) An encrypted blob offers no zero-copy hint: ciphertext can never reach the sendfile path.
    assert!(
        store
            .open_raw(
                &enc.storage_path,
                None,
                BlobCipher::AuthenticatedV3(dek.into()),
                &enc.compression,
                enc.size_logical,
            )
            .await
            .unwrap()
            .zero_copy
            .is_none()
    );
}

/// An encrypted object encrypts even when the bucket has no compression policy: SSE flows through
/// the block container with `CompressionAlgorithm::None`, and the wrong DEK (or no DEK) fails to
/// decrypt rather than leaking plaintext.
#[tokio::test]
async fn encrypted_without_compression_and_wrong_dek_fails() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = (0..20_000u32).map(|i| (i % 256) as u8).collect();
    let dek = [0x22u8; 32];

    let enc = store
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 4096),
            opts_encrypted(None, "application/octet-stream", dek),
        )
        .await
        .unwrap();
    // Even with no compression policy, the object is stored encrypted (uncompressed descriptor).
    assert!(matches!(
        enc.compression,
        CompressionDescriptor::Uncompressed
    ));

    // Correct DEK reads the original bytes.
    assert_eq!(
        read_all_dek(
            &store,
            &enc.storage_path,
            None,
            Some(dek),
            &enc.compression,
            enc.size_logical,
        )
        .await
        .unwrap(),
        data
    );
    // The wrong DEK fails authentication.
    let wrong = read_all_dek(
        &store,
        &enc.storage_path,
        None,
        Some([0x23u8; 32]),
        &enc.compression,
        enc.size_logical,
    )
    .await;
    assert!(matches!(
        wrong,
        Err(cairn_types::error::BlobError::Corruption(_))
    ));
    // A no-DEK read is now REFUSED. This assertion used to say the opposite: the descriptor+DEK
    // contract (audit #18) had the blob layer trust the caller's signals, so this read returned the
    // raw CRNB-container bytes — "never the plaintext", which was true and beside the point. A
    // caller that got ciphertext back with an `Ok` shipped it: that is exactly how replication
    // mirrored garbage. The independently trusted logical size keeps metadata authoritative for
    // framing without content-sniffing legitimate plaintext bytes.
    let none = read_all_dek(
        &store,
        &enc.storage_path,
        None,
        None,
        &enc.compression,
        enc.size_logical,
    )
    .await;
    assert!(
        matches!(&none, Err(cairn_types::error::BlobError::Corruption(m)) if m.contains("trusted metadata")),
        "a no-DEK read of an encrypted blob must fail closed, got: {none:?}"
    );
}

/// An old-format (unencrypted) blob still reads unchanged through `open_raw` with
/// `KnownPlaintext`, while a stray encrypted declaration is refused because metadata and framing
/// differ, confirming the version gate keeps backward compatibility.
#[tokio::test]
async fn old_unencrypted_blob_reads_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = b"plaintext payload that compresses "
        .iter()
        .copied()
        .cycle()
        .take(8000)
        .collect();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 512,
    };
    let staged = store
        .stage_fixture(&b, body(data.clone()), opts(Some(policy), "text/plain"))
        .await
        .unwrap();
    // Reads via `open_raw(KnownPlaintext)` (twice, once through each helper) both succeed and match.
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical,
        )
        .await,
        data
    );
    assert_eq!(
        read_all_dek(
            &store,
            &staged.storage_path,
            None,
            None,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap(),
        data
    );
}

#[tokio::test]
async fn precompressed_content_type_stored_raw() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 1024,
    };
    // Even with a compression policy, image/* is stored uncompressed.
    let staged = store
        .stage_fixture(&b, body(vec![1u8; 5000]), opts(Some(policy), "image/jpeg"))
        .await
        .unwrap();
    assert!(matches!(
        staged.compression,
        CompressionDescriptor::Uncompressed
    ));
}

#[tokio::test]
async fn size_ceiling_aborts() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let mut o = opts(None, "application/octet-stream");
    o.size_ceiling = 100;
    let err = store
        .stage_fixture(&b, body(vec![0u8; 500]), o)
        .await
        .unwrap_err();
    assert!(matches!(err, BlobError::SizeExceeded));
    // The admitted artifact stays owned until the retained recovery consumer cleans it.
    let staging = dir.path().join(".staging");
    let mut count = 0;
    let mut rd = tokio::fs::read_dir(&staging).await.unwrap();
    while let Some(e) = rd.next_entry().await.unwrap() {
        if e.file_type().await.unwrap().is_file() {
            count += 1;
        }
    }
    assert_eq!(count, 1, "failed staging remains journal-owned");
}

#[tokio::test]
async fn multipart_assembly_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "roundtrip-1",
            body(b"part-one-".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "roundtrip-2",
            body(b"part-two".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let refs = vec![
        PartRef {
            part_number: 1,
            storage_path: p1.storage_path.clone(),
            size: p1.size,
            cipher: BlobCipher::KnownPlaintext,
        },
        PartRef {
            part_number: 2,
            storage_path: p2.storage_path.clone(),
            size: p2.size,
            cipher: BlobCipher::KnownPlaintext,
        },
    ];
    let assembled = store
        .assemble_fixture(&b, &refs, opts(None, "text/plain"))
        .await
        .unwrap();
    assert_eq!(assembled.size_logical, (p1.size + p2.size));
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        b"part-one-part-two"
    );
    for part in [&p1, &p2] {
        let (cleanup, lease) = fixture_storage_cleanup(
            BucketName::parse("fixture-bucket").unwrap(),
            part.storage_path.clone(),
        );
        store
            .cleanup_storage(&cleanup, lease.try_child().unwrap())
            .await
            .unwrap();
        store.cleanup_storage(&cleanup, lease).await.unwrap(); // exact idempotent retry
    }
    assert!(
        !dir.path()
            .join(format!(".staging/multipart/{upload}"))
            .exists()
    );
}

#[tokio::test]
async fn assembly_reads_plaintext_parts_across_multiple_read_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("assembly-chunks").unwrap();
    let upload = UploadId::generate();
    // Larger than one assembly read job and not a multiple of it, so the final short read and the
    // boundary between jobs are both exercised.
    let payload: Vec<u8> = (0..(1024 * 1024 + 7)).map(|i| (i % 251) as u8).collect();
    let part = store
        .stage_part_fixture(
            &upload,
            1,
            "large-plaintext",
            body(payload.clone()),
            ChecksumSet::none(),
            2 << 20,
            None,
        )
        .await
        .unwrap();
    let assembled = store
        .assemble_fixture(
            &b,
            &[PartRef {
                part_number: 1,
                storage_path: part.storage_path.clone(),
                size: part.size,
                cipher: BlobCipher::KnownPlaintext,
            }],
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(assembled.size_logical, payload.len() as u64);
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        payload
    );
}

#[tokio::test]
async fn assemble_enforces_size_ceiling() {
    // Audit 2026-07: the multipart total must be bounded by size_ceiling, exactly as a single PUT is.
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "bounded-1",
            body(b"part-one-".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "bounded-2",
            body(b"part-two".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let refs = vec![
        PartRef {
            part_number: 1,
            storage_path: p1.storage_path.clone(),
            size: p1.size,
            cipher: BlobCipher::KnownPlaintext,
        },
        PartRef {
            part_number: 2,
            storage_path: p2.storage_path.clone(),
            size: p2.size,
            cipher: BlobCipher::KnownPlaintext,
        },
    ];
    // The parts total 17 bytes; a 10-byte ceiling must reject the assembly.
    let tight = StageOptions {
        size_ceiling: 10,
        content_type: "text/plain".to_owned(),
        ..StageOptions::default()
    };
    assert!(matches!(
        store.assemble_fixture(&b, &refs, tight).await,
        Err(BlobError::SizeExceeded)
    ));
    // A generous ceiling assembles fine.
    assert!(
        store
            .assemble_fixture(&b, &refs, opts(None, "text/plain"))
            .await
            .is_ok()
    );
    for part in [&p1, &p2] {
        let (cleanup, lease) = fixture_storage_cleanup(
            BucketName::parse("fixture-bucket").unwrap(),
            part.storage_path.clone(),
        );
        store.cleanup_storage(&cleanup, lease).await.unwrap();
    }
}

#[tokio::test]
async fn reconcile_reclaims_orphans_only() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let keep = store
        .stage_fixture(&b, body(b"keep".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let orphan = store
        .stage_fixture(&b, body(b"orphan".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();

    // The oracle says only `keep` is referenced by metadata.
    let mut live = std::collections::HashSet::new();
    live.insert(keep.storage_path.as_str().to_owned());
    let oracle = SetReconcileOracle {
        live_paths: live,
        live_uploads: Default::default(),
        live_multipart_paths: Default::default(),
    };

    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.orphans_reclaimed, 1);
    // keep is still readable, orphan is gone.
    assert_eq!(
        read_all(
            &store,
            &keep.storage_path,
            None,
            &keep.compression,
            keep.size_logical,
        )
        .await,
        b"keep"
    );
    assert!(matches!(
        store
            .open_raw(
                &orphan.storage_path,
                None,
                BlobCipher::KnownPlaintext,
                &orphan.compression,
                orphan.size_logical,
            )
            .await,
        Err(BlobError::NotFound)
    ));
}

#[tokio::test]
async fn multipart_attempt_cleanup_is_deterministic_and_live_session_reconcile_is_path_exact() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let upload = UploadId::generate();
    let keep = store
        .stage_part_fixture(
            &upload,
            1,
            "keep-attempt",
            body(b"keep".to_vec()),
            ChecksumSet::none(),
            1024,
            None,
        )
        .await
        .unwrap();
    let orphan = store
        .stage_part_fixture(
            &upload,
            2,
            "orphan-attempt",
            body(b"orphan".to_vec()),
            ChecksumSet::none(),
            1024,
            None,
        )
        .await
        .unwrap();

    let oracle = SetReconcileOracle {
        live_paths: Default::default(),
        live_uploads: [upload.as_str().to_owned()].into_iter().collect(),
        live_multipart_paths: [keep.storage_path.as_str().to_owned()]
            .into_iter()
            .collect(),
    };
    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.sessions_cleaned, 0);
    assert_eq!(report.staging_cleaned, 1);
    assert!(
        tokio::fs::try_exists(dir.path().join(keep.storage_path.as_str()))
            .await
            .unwrap()
    );
    assert!(
        !tokio::fs::try_exists(dir.path().join(orphan.storage_path.as_str()))
            .await
            .unwrap()
    );

    let unrelated = store
        .stage_part_fixture(
            &upload,
            1,
            "unrelated-attempt",
            body(b"unrelated".to_vec()),
            ChecksumSet::none(),
            1024,
            None,
        )
        .await
        .unwrap();
    let (cleanup, lease) = fixture_storage_cleanup(
        BucketName::parse("fixture-bucket").unwrap(),
        keep.storage_path.clone(),
    );
    store
        .cleanup_storage(&cleanup, lease.try_child().unwrap())
        .await
        .unwrap();
    assert!(
        !tokio::fs::try_exists(dir.path().join(keep.storage_path.as_str()))
            .await
            .unwrap()
    );
    // Idempotent: a retry after the file is already absent is still success.
    store.cleanup_storage(&cleanup, lease).await.unwrap();
    assert!(
        dir.path().join(unrelated.storage_path.as_str()).exists(),
        "exact cleanup preserves another attempt of the same part number"
    );
}

/// A blob younger than the staging safety margin must NOT be reclaimed even when the oracle reports
/// it as not-live: it may be an in-flight PUT whose metadata row has not yet committed (audit #7).
#[tokio::test]
async fn reconcile_skips_recent_orphan_within_safety_margin() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let orphan = store
        .stage_fixture(&b, body(b"fresh".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    // The oracle says nothing is live, but the just-written blob is within the safety margin.
    let oracle = SetReconcileOracle {
        live_paths: Default::default(),
        live_uploads: Default::default(),
        live_multipart_paths: Default::default(),
    };
    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                staging_safety_margin_secs: 3600,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        report.orphans_reclaimed, 0,
        "a blob younger than the safety margin must not be reclaimed"
    );
    assert_eq!(
        read_all(
            &store,
            &orphan.storage_path,
            None,
            &orphan.compression,
            orphan.size_logical,
        )
        .await,
        b"fresh"
    );
}

#[tokio::test]
async fn reconcile_prunes_emptied_bucket_dir() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("doomed").unwrap();
    // One bucket whose only blob is an orphan, and a second bucket whose blob is live.
    store
        .stage_fixture(&b, body(b"orphan".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let kb = BucketName::parse("kept").unwrap();
    let keep = store
        .stage_fixture(&kb, body(b"keep".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();

    let mut live = std::collections::HashSet::new();
    live.insert(keep.storage_path.as_str().to_owned());
    let oracle = SetReconcileOracle {
        live_paths: live,
        live_uploads: Default::default(),
        live_multipart_paths: Default::default(),
    };

    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.orphans_reclaimed, 1);
    // The emptied bucket directory is pruned; the populated one survives.
    assert_eq!(report.dirs_pruned, 1, "emptied bucket dir is pruned");
    assert!(
        !tokio::fs::try_exists(dir.path().join("doomed"))
            .await
            .unwrap(),
        "doomed bucket dir removed once empty"
    );
    assert!(
        tokio::fs::try_exists(dir.path().join("kept"))
            .await
            .unwrap(),
        "kept bucket dir preserved"
    );
}

#[tokio::test]
async fn reconcile_honours_parallelism_across_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    // Several buckets, each with a single orphan blob, reconciled with bounded concurrency.
    for n in 0..6 {
        let b = BucketName::parse(&format!("bucket-{n}")).unwrap();
        store
            .stage_fixture(&b, body(vec![n as u8; 8]), opts(None, "text/plain"))
            .await
            .unwrap();
    }
    let oracle = SetReconcileOracle::default(); // nothing is live
    let opts = ReconcileOpts {
        parallelism: 3,
        // margin 0 so the just-staged orphans are reclaimed immediately (this test exercises
        // parallel reclamation, not the safety margin).
        staging_safety_margin_secs: 0,
        ..ReconcileOpts::default()
    };
    let report = store.reconcile_fixture(&oracle, opts).await.unwrap();
    assert_eq!(report.blobs_scanned, 6);
    assert_eq!(report.orphans_reclaimed, 6);
    assert_eq!(report.dirs_pruned, 6, "every emptied bucket dir is pruned");
}

#[cfg(unix)]
#[tokio::test]
async fn single_filesystem_check_passes() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    // Data root and its in-root staging dir share a filesystem, so the startup check is Ok.
    store.check_single_filesystem().unwrap();
}

#[tokio::test]
async fn exact_cleanup_is_idempotent_and_paths_are_safe() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let staged = store
        .stage_fixture(&b, body(b"x".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let (cleanup, lease) = fixture_storage_cleanup(b.clone(), staged.storage_path.clone());
    store
        .cleanup_storage(&cleanup, lease.try_child().unwrap())
        .await
        .unwrap();
    store.cleanup_storage(&cleanup, lease).await.unwrap(); // idempotent absence barrier
    assert!(!dir.path().join(staged.storage_path.as_str()).exists());

    // A traversal path is rejected structurally.
    let evil = StoragePath::from_string("../../../etc/passwd".to_owned());
    assert!(
        store
            .open_raw(
                &evil,
                None,
                BlobCipher::KnownPlaintext,
                &CompressionDescriptor::Uncompressed,
                0,
            )
            .await
            .is_err()
    );
}

/// `stage_part` computes the requested supplementary checksum over the part's plaintext (composite
/// multipart checksums, Phase 1): a CRC32 request returns the documented base64 CRC32 of the part's
/// bytes, and no checksum is returned when none is requested. Fails before this change (the field and
/// the `checksums` parameter did not exist).
#[tokio::test]
async fn stage_part_computes_requested_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let upload = UploadId::generate();
    // CRC32("abc") = 0x352441C2; base64 of the big-endian bytes is "NSRBwg==".
    let staged = store
        .stage_part_fixture(
            &upload,
            1,
            "checksum-1",
            body(b"abc".to_vec()),
            ChecksumSet(vec![ChecksumAlgorithm::Crc32]),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    assert_eq!(staged.checksums.len(), 1);
    assert_eq!(staged.checksums[0].algorithm, ChecksumAlgorithm::Crc32);
    assert_eq!(staged.checksums[0].value, "NSRBwg==");

    // No algorithm requested -> no supplementary checksum computed.
    let plain = store
        .stage_part_fixture(
            &upload,
            2,
            "checksum-2",
            body(b"abc".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    assert!(plain.checksums.is_empty());
}

/// `assemble` honors `opts.extra_checksums`, recomputing a whole-object checksum over the assembled
/// plaintext: the CRC64NVME of two assembled parts equals the CRC64NVME of the same concatenated
/// bytes staged as a single object. Fails before this change (`assemble` returned `Vec::new()`).
#[tokio::test]
async fn assemble_honors_extra_checksums_whole_object() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "whole-checksum-1",
            body(b"part-one-".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "whole-checksum-2",
            body(b"part-two".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let refs = vec![
        PartRef {
            part_number: 1,
            storage_path: p1.storage_path.clone(),
            size: p1.size,
            cipher: BlobCipher::KnownPlaintext,
        },
        PartRef {
            part_number: 2,
            storage_path: p2.storage_path.clone(),
            size: p2.size,
            cipher: BlobCipher::KnownPlaintext,
        },
    ];
    let assemble_opts = StageOptions {
        extra_checksums: ChecksumSet(vec![ChecksumAlgorithm::Crc64Nvme]),
        size_ceiling: 100 * 1024 * 1024,
        content_type: "text/plain".to_owned(),
        ..StageOptions::default()
    };
    let assembled = store
        .assemble_fixture(&b, &refs, assemble_opts)
        .await
        .unwrap();
    let assembled_crc = assembled
        .checksums
        .iter()
        .find(|c| c.algorithm == ChecksumAlgorithm::Crc64Nvme)
        .expect("crc64nvme present");

    // The same concatenated bytes staged as a single object must carry the identical whole-object
    // CRC64NVME — proving assembly recomputes over the plaintext, not a checksum-of-checksums.
    let whole = StageOptions {
        extra_checksums: ChecksumSet(vec![ChecksumAlgorithm::Crc64Nvme]),
        size_ceiling: 100 * 1024 * 1024,
        content_type: "text/plain".to_owned(),
        ..StageOptions::default()
    };
    let single = store
        .stage_fixture(&b, body(b"part-one-part-two".to_vec()), whole)
        .await
        .unwrap();
    let single_crc = single
        .checksums
        .iter()
        .find(|c| c.algorithm == ChecksumAlgorithm::Crc64Nvme)
        .expect("crc64nvme present");
    assert_eq!(assembled_crc.value, single_crc.value);
    assert_eq!(
        assembled.internal_blake3,
        blake3::hash(b"part-one-part-two").to_hex().to_string()
    );
    assert_eq!(assembled.internal_blake3, single.internal_blake3);
    assert_eq!(assembled.internal_sha256, None);
    assert_eq!(single.internal_sha256, None);
    assert_eq!(
        single.checksums.len(),
        1,
        "internal SHA256 must not become a client checksum"
    );
}

/// Completing plaintext parts on a reflink-capable filesystem shares extents instead of rewriting
/// them, and the completed object is independent of the parts afterwards. The bytes, size and BLAKE3
/// baseline are identical whether or not the filesystem can clone. With
/// `CAIRN_REQUIRE_REFLINK=1` (the dedicated CI job) the clone must actually have happened, which is
/// proved by free space: a rewrite of the ~4.1 MiB object would consume it, a clone does not.
#[cfg(unix)]
#[tokio::test]
async fn reflink_completion_matches_streaming_bytes_and_shares_extents() {
    let strict = std::env::var("CAIRN_REQUIRE_REFLINK").is_ok_and(|value| value == "1");
    let holder = match std::env::var_os("CAIRN_REFLINK_TEST_DIR") {
        Some(root) => {
            std::fs::create_dir_all(&root).unwrap();
            tempfile::tempdir_in(root).unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    };
    let dir = holder.path();
    let store = LocalBlobStore::open(dir, cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(false);
    let bucket = BucketName::parse("reflink-bkt").unwrap();
    let upload = UploadId::generate();

    // Two block-aligned parts (cloneable) and an unaligned tail (copied), so one completion
    // exercises both placement arms.
    let sizes = [2 * 1024 * 1024, 2 * 1024 * 1024, 100_003];
    let mut expected = Vec::new();
    let mut refs = Vec::new();
    for (index, size) in sizes.iter().enumerate() {
        let bytes: Vec<u8> = (0..*size)
            .map(|offset| ((offset * 31 + index * 7) % 251) as u8)
            .collect();
        let staged = store
            .stage_part_fixture(
                &upload,
                u16::try_from(index + 1).unwrap(),
                &format!("reflink-attempt-{index}"),
                body(bytes.clone()),
                ChecksumSet::none(),
                1 << 30,
                None,
            )
            .await
            .unwrap();
        refs.push(PartRef {
            part_number: u16::try_from(index + 1).unwrap(),
            storage_path: staged.storage_path.clone(),
            size: staged.size,
            cipher: BlobCipher::KnownPlaintext,
        });
        expected.extend_from_slice(&bytes);
    }

    let free_bytes = || {
        let stat = rustix::fs::statvfs(dir).unwrap();
        stat.f_bfree * stat.f_frsize
    };
    let before = free_bytes();
    let assembled = store
        .with_io_uring(cfg!(feature = "io-uring"))
        .assemble_fixture(&bucket, &refs, opts(None, "application/octet-stream"))
        .await
        .unwrap();
    let consumed = before.saturating_sub(free_bytes());

    assert_eq!(assembled.size_logical, expected.len() as u64);
    assert_eq!(assembled.size_physical, expected.len() as u64);
    assert_eq!(
        assembled.internal_blake3,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(raw_blob_bytes(dir, &assembled.storage_path), expected);
    if strict {
        assert!(
            consumed < 1024 * 1024,
            "CAIRN_REQUIRE_REFLINK=1 but completion consumed {consumed} bytes of a ~4.1 MiB \
             object: the part extents were copied, not cloned"
        );
    }

    // Copy-on-write independence: removing every part must not change the completed object.
    for part in &refs {
        std::fs::remove_file(dir.join(part.storage_path.as_str())).unwrap();
    }
    assert_eq!(raw_blob_bytes(dir, &assembled.storage_path), expected);
}

/// An object staged through the io_uring write path reads back byte-for-byte identically and with
/// the same ETag as the same bytes staged through the default `tokio::fs` path. This exercises the
/// dedicated io_uring executor end to end: create the staging tmp, stream the payload, fsync,
/// rename, fsync the bucket dir (the F-1 ordering), then read the committed blob back. Multi-chunk
/// and large bodies confirm the running-offset positional writes reassemble correctly.
#[cfg(feature = "io-uring")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn io_uring_staged_object_reads_back_identically() {
    let dir = tempfile::tempdir().unwrap();
    // Two stores over the same root: one forced onto the io_uring path, one onto tokio::fs.
    let uring = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(true);
    let epoll = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(false);
    let b = BucketName::parse("bkt").unwrap();

    // A payload large enough to span many write chunks, delivered in small chunks.
    let data: Vec<u8> = (0..3 * (1u32 << 18) + 117)
        .map(|i| i.wrapping_mul(2_654_435_761) as u8)
        .collect();

    let via_uring = uring
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 7000),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    let via_epoll = epoll
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 7000),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();

    // Same plaintext MD5/ETag and size from both backends.
    assert_eq!(via_uring.etag.as_str(), via_epoll.etag.as_str());
    assert_eq!(via_uring.size_logical, data.len() as u64);
    assert_eq!(via_uring.size_physical, via_epoll.size_physical);

    // The blob committed by the io_uring path reads back byte-for-byte.
    assert_eq!(
        read_all(
            &uring,
            &via_uring.storage_path,
            None,
            &via_uring.compression,
            via_uring.size_logical,
        )
        .await,
        data
    );
    // And it is fully readable through a store using the default backend, too — the on-disk
    // artifact is identical regardless of which path wrote it.
    assert_eq!(
        read_all(
            &epoll,
            &via_uring.storage_path,
            None,
            &via_uring.compression,
            via_uring.size_logical,
        )
        .await,
        data
    );

    // A ranged read of the io_uring-staged blob returns the matching slice.
    let range = ByteRange {
        offset: 100_000,
        length: 4096,
    };
    assert_eq!(
        read_all(
            &uring,
            &via_uring.storage_path,
            Some(range),
            &via_uring.compression,
            via_uring.size_logical,
        )
        .await,
        &data[100_000..104_096]
    );
}

/// The io_uring path honours the durable-commit ordering across compression, encryption, and
/// multipart assembly: each variant staged through io_uring round-trips to the original bytes.
#[cfg(feature = "io-uring")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn io_uring_compressed_encrypted_and_multipart_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(true);
    let b = BucketName::parse("bkt").unwrap();
    let data: Vec<u8> = b"the quick brown fox "
        .iter()
        .copied()
        .cycle()
        .take(40_000)
        .collect();
    let policy = CompressionPolicy {
        algorithm: CompressionAlgorithm::Zstd,
        block_size: 4096,
    };
    let dek = [0x5au8; 32];

    // Compressed + encrypted single-shot stage via io_uring.
    let enc = store
        .stage_fixture(
            &b,
            chunked_body(data.clone(), 1234),
            opts_encrypted(Some(policy), "text/plain", dek),
        )
        .await
        .unwrap();
    assert!(enc.size_physical < enc.size_logical, "compressed on disk");
    assert_eq!(
        read_all_dek(
            &store,
            &enc.storage_path,
            None,
            Some(dek),
            &enc.compression,
            enc.size_logical,
        )
        .await
        .unwrap(),
        data
    );

    // Multipart parts staged + assembled via io_uring.
    let upload = UploadId::generate();
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "uring-1",
            body(b"uring-part-one-".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "uring-2",
            body(b"uring-part-two".to_vec()),
            ChecksumSet::none(),
            1 << 20,
            None,
        )
        .await
        .unwrap();
    let refs = vec![
        PartRef {
            part_number: 1,
            storage_path: p1.storage_path.clone(),
            size: p1.size,
            cipher: BlobCipher::KnownPlaintext,
        },
        PartRef {
            part_number: 2,
            storage_path: p2.storage_path.clone(),
            size: p2.size,
            cipher: BlobCipher::KnownPlaintext,
        },
    ];
    let assembled = store
        .assemble_fixture(&b, &refs, opts(None, "text/plain"))
        .await
        .unwrap();
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        b"uring-part-one-uring-part-two"
    );
    for part in [&p1, &p2] {
        let (cleanup, lease) = fixture_storage_cleanup(
            BucketName::parse("fixture-bucket").unwrap(),
            part.storage_path.clone(),
        );
        store.cleanup_storage(&cleanup, lease).await.unwrap();
    }
}

/// A lightweight, opt-in throughput probe comparing the io_uring staging-write backend against the
/// default `tokio::fs` backend over the same data root. It is `#[ignore]`d so it never runs in the
/// normal gate (it does real fsyncs and depends on the host's storage), but can be invoked with
/// `cargo test -p cairn-blob --features io-uring -- --ignored --nocapture uring_vs_epoll`.
/// Reports MB/s for each backend and the relative delta. Not an assertion of a performance target;
/// io_uring's win is workload- and kernel-dependent (it shines most under high concurrency, which
/// a single-threaded loop understates).
#[cfg(feature = "io-uring")]
#[ignore = "benchmark: run explicitly with --ignored"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uring_vs_epoll_staging_throughput() {
    use std::time::Instant;

    initialize_uring_benchmark();
    async fn run(store: &LocalBlobStore, payload: &[u8], iters: u32) -> f64 {
        let b = BucketName::parse("bench").unwrap();
        // Warm up so directory-creation and first-touch costs don't skew the timed loop.
        for _ in 0..4 {
            store
                .stage_fixture(
                    &b,
                    body(payload.to_vec()),
                    opts(None, "application/octet-stream"),
                )
                .await
                .unwrap();
        }
        let start = Instant::now();
        for _ in 0..iters {
            store
                .stage_fixture(
                    &b,
                    body(payload.to_vec()),
                    opts(None, "application/octet-stream"),
                )
                .await
                .unwrap();
        }
        let elapsed = start.elapsed().as_secs_f64();
        let total_bytes = (payload.len() as f64) * (iters as f64);
        (total_bytes / (1024.0 * 1024.0)) / elapsed
    }

    let payload = vec![0xABu8; 1 << 20]; // 1 MiB objects
    let iters = 200u32;

    let dir_u = tempfile::tempdir().unwrap();
    let uring = LocalBlobStore::open(dir_u.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(true);
    let dir_e = tempfile::tempdir().unwrap();
    let epoll = LocalBlobStore::open(dir_e.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap()
        .with_io_uring(false);

    let uring_mibs = run(&uring, &payload, iters).await;
    let epoll_mibs = run(&epoll, &payload, iters).await;
    let delta_pct = (uring_mibs - epoll_mibs) / epoll_mibs * 100.0;
    println!(
        "staging throughput ({iters}x1MiB): io_uring={uring_mibs:.1} MiB/s, \
         tokio::fs={epoll_mibs:.1} MiB/s, delta={delta_pct:+.1}%"
    );
}

/// Concurrent staging throughput: io_uring's advantage shows when many writes overlap (it batches
/// submissions to the kernel and overlaps fsync/rename), not on a serial loop. Run with multiple
/// io_uring reactor threads: `CAIRN_URING_THREADS=4 cargo test -p cairn-blob --release --features
/// io-uring -- --ignored --nocapture uring_vs_epoll_concurrent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
#[cfg(feature = "io-uring")]
async fn uring_vs_epoll_concurrent_staging() {
    use std::sync::Arc;
    use std::time::Instant;

    initialize_uring_benchmark();

    async fn run(store: Arc<LocalBlobStore>, payload: Arc<Vec<u8>>, conc: usize, per: u32) -> f64 {
        let b = BucketName::parse("bench").unwrap();
        for _ in 0..4 {
            store
                .stage_fixture(
                    &b,
                    body(payload.to_vec()),
                    opts(None, "application/octet-stream"),
                )
                .await
                .unwrap();
        }
        let start = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..conc {
            let (s, p) = (store.clone(), payload.clone());
            set.spawn(async move {
                let b = BucketName::parse("bench").unwrap();
                for _ in 0..per {
                    s.stage_fixture(&b, body(p.to_vec()), opts(None, "application/octet-stream"))
                        .await
                        .unwrap();
                }
            });
        }
        while set.join_next().await.is_some() {}
        let elapsed = start.elapsed().as_secs_f64();
        let total = payload.len() as f64 * conc as f64 * per as f64;
        (total / (1024.0 * 1024.0)) / elapsed
    }

    let payload = Arc::new(vec![0xABu8; 256 * 1024]); // 256 KiB
    let (conc, per) = (32usize, 16u32);

    let du = tempfile::tempdir().unwrap();
    let uring = Arc::new(
        LocalBlobStore::open(du.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap()
            .with_io_uring(true),
    );
    let de = tempfile::tempdir().unwrap();
    let epoll = Arc::new(
        LocalBlobStore::open(de.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap()
            .with_io_uring(false),
    );

    let u = run(uring, payload.clone(), conc, per).await;
    let e = run(epoll, payload, conc, per).await;
    println!(
        "CONCURRENT staging ({conc} workers x {per} x 256KiB): io_uring={u:.1} MiB/s, \
         tokio::fs={e:.1} MiB/s, delta={:+.1}%",
        (u - e) / e * 100.0
    );
}

#[cfg(feature = "io-uring")]
fn initialize_uring_benchmark() {
    let threads = std::env::var("CAIRN_URING_THREADS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(std::num::NonZeroUsize::MIN);
    assert!(
        LocalBlobStore::preflight_io_uring(threads).unwrap(),
        "this benchmark requires io_uring"
    );
}

// ---------------------------------------------------------------------------------------------
// Part-level SSE at rest (ARCH 27, Increment 3a). A part staged with a per-part DEK is ciphertext
// on disk; `assemble` decrypts it on read (via `PartRef.cipher`) before hashing + re-encoding. All
// real ciphertext/nonce assertions run here against the on-disk `LocalBlobStore`, never a double.
// ---------------------------------------------------------------------------------------------

/// Read a staged/committed blob file's raw on-disk bytes given its logical `StoragePath`.
fn raw_blob_bytes(dir: &std::path::Path, path: &StoragePath) -> Vec<u8> {
    std::fs::read(dir.join(path.as_str())).unwrap()
}

/// Convert a current authenticated v3 CRNB fixture to the historical encrypted-v2 layout. Block
/// ciphertext is unchanged; v2 omitted the 32-byte metadata tag and used trailer version 2.
fn encrypted_v3_to_legacy_v2(mut raw: Vec<u8>) -> Vec<u8> {
    const TRAILER_LEN: usize = 34;
    const METADATA_TAG_LEN: usize = 32;
    let trailer_start = raw.len() - TRAILER_LEN;
    assert_eq!(&raw[trailer_start..trailer_start + 4], b"CRNB");
    assert_eq!(raw[trailer_start + 4], 3);
    raw.drain(trailer_start - METADATA_TAG_LEN..trailer_start);
    let trailer_start = raw.len() - TRAILER_LEN;
    raw[trailer_start + 4] = 2;
    raw
}

/// Reproduce the legacy-v2 compressed-to-raw reinterpretation: the encrypted block bytes remain
/// authenticated, but the unauthenticated index flag and logical lengths are changed so the shorter
/// compressed payload could otherwise be returned as plaintext.
fn forge_legacy_v2_compressed_block_as_raw(raw: &mut [u8]) -> u64 {
    const TRAILER_LEN: usize = 34;
    const GCM_TAG_LEN: u32 = 16;
    let trailer_start = raw.len() - TRAILER_LEN;
    assert_eq!(raw[trailer_start + 4], 2);
    assert_eq!(
        u32::from_le_bytes(
            raw[trailer_start + 18..trailer_start + 22]
                .try_into()
                .unwrap()
        ),
        1,
        "fixture must contain exactly one block"
    );
    let index_offset = u64::from_le_bytes(
        raw[trailer_start + 22..trailer_start + 30]
            .try_into()
            .unwrap(),
    ) as usize;
    assert_eq!(
        u32::from_le_bytes(
            raw[trailer_start + 30..trailer_start + 34]
                .try_into()
                .unwrap()
        ),
        9
    );
    let physical_len = u32::from_le_bytes(raw[index_offset..index_offset + 4].try_into().unwrap());
    let forged_logical_len = physical_len
        .checked_sub(GCM_TAG_LEN)
        .expect("encrypted block includes its GCM tag");
    let original_logical_len =
        u32::from_le_bytes(raw[index_offset + 4..index_offset + 8].try_into().unwrap());
    assert_eq!(raw[index_offset + 8], 1, "fixture block must compress");
    assert!(
        forged_logical_len < original_logical_len,
        "fixture must have a shorter compressed payload"
    );
    raw[index_offset + 4..index_offset + 8].copy_from_slice(&forged_logical_len.to_le_bytes());
    raw[index_offset + 8] = 0;
    raw[trailer_start + 10..trailer_start + 18]
        .copy_from_slice(&u64::from(forged_logical_len).to_le_bytes());
    u64::from(forged_logical_len)
}

fn part_ref(part_number: u16, staged: &StagedPart, dek: Option<[u8; 32]>) -> PartRef {
    PartRef {
        part_number,
        storage_path: staged.storage_path.clone(),
        size: staged.size,
        cipher: match dek {
            Some(dek) => BlobCipher::AuthenticatedV3(dek.into()),
            None => BlobCipher::KnownPlaintext,
        },
    }
}

/// The store-level GET seam must bind a legacy-v2 file's unauthenticated logical length to the
/// independently trusted object row. Otherwise an attacker who can edit storage can flip a
/// compressed block to raw and shrink both unauthenticated length fields, returning authenticated
/// compressed bytes as object plaintext.
#[tokio::test]
async fn legacy_v2_open_raw_rejects_flag_and_logical_length_forgery() {
    use futures_util::StreamExt;

    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("bkt").unwrap();
    let dek = [0x62u8; 32];
    let plaintext = vec![b'A'; 1024];
    let staged = store
        .stage_fixture(
            &bucket,
            body(plaintext.clone()),
            opts_encrypted(
                Some(CompressionPolicy {
                    algorithm: CompressionAlgorithm::Zstd,
                    block_size: 1024,
                }),
                "application/octet-stream",
                dek,
            ),
        )
        .await
        .unwrap();
    let disk_path = dir.path().join(staged.storage_path.as_str());
    let valid_v2 = encrypted_v3_to_legacy_v2(raw_blob_bytes(dir.path(), &staged.storage_path));
    std::fs::write(&disk_path, &valid_v2).unwrap();

    // Compatibility control: an untampered legacy file remains byte-exact.
    let mut handle = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::LegacyV2(dek.into()),
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap();
    let mut got = Vec::new();
    while let Some(chunk) = handle.body.next().await {
        got.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(got, plaintext);

    let mut forged = valid_v2;
    let forged_len = forge_legacy_v2_compressed_block_as_raw(&mut forged);
    assert_ne!(forged_len, staged.size_logical);
    std::fs::write(&disk_path, forged).unwrap();
    let opened = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::LegacyV2(dek.into()),
            &staged.compression,
            staged.size_logical,
        )
        .await;
    assert!(
        matches!(opened, Err(BlobError::Corruption(_))),
        "trusted object length must reject the compressed-to-raw legacy-v2 forgery"
    );
}

/// Multipart assembly must pass each metadata row's trusted part size into the legacy reader.
/// Historically the stream cap alone could accept a shorter row and silently assemble a truncated
/// object; the reader must now reject the mismatch before returning any plaintext.
#[tokio::test]
async fn legacy_v2_multipart_rejects_part_size_mismatch_instead_of_truncating() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let dek = [0x73u8; 32];
    let plaintext = vec![b'P'; 4096];
    let staged = store
        .stage_part_fixture(
            &upload,
            1,
            "legacy-v2-size",
            body(plaintext.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some(dek.into()),
        )
        .await
        .unwrap();
    let disk_path = dir.path().join(staged.storage_path.as_str());
    let valid_v2 = encrypted_v3_to_legacy_v2(raw_blob_bytes(dir.path(), &staged.storage_path));
    std::fs::write(&disk_path, valid_v2).unwrap();

    // Compatibility control: the metadata-backed legacy declaration assembles byte-exact.
    let valid_ref = PartRef {
        part_number: 1,
        storage_path: staged.storage_path.clone(),
        size: staged.size,
        cipher: BlobCipher::LegacyV2(dek.into()),
    };
    let assembled = store
        .assemble_fixture(
            &bucket,
            std::slice::from_ref(&valid_ref),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        plaintext
    );

    let mismatched_ref = PartRef {
        size: staged.size - 1,
        ..valid_ref
    };
    let result = store
        .assemble_fixture(
            &bucket,
            &[mismatched_ref],
            opts(None, "application/octet-stream"),
        )
        .await;
    assert!(
        matches!(result, Err(BlobError::Corruption(_))),
        "trusted multipart size mismatch must fail closed instead of truncating"
    );
    let leaked: Vec<_> = std::fs::read_dir(dir.path().join(".staging"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert_eq!(
        leaked.len(),
        1,
        "failed legacy-v2 assembly retains its admitted artifact"
    );
}

/// The crash-test seam must fire only after the new session directory's entry has been synced in
/// `.staging/multipart`, and before a part file is created. The failpoint makes that ordering
/// executable for the remount/power-loss harness instead of leaving it as a comment.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_part_failpoint_leaves_a_session_directory_but_no_part_file() {
    let _scenario = fail::FailScenario::setup();
    fail::cfg("blob_after_multipart_session_dir", "panic").unwrap();

    let root = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let upload = UploadId::generate();
    let task_store = store.clone();
    let task_upload = upload.clone();
    let task = tokio::spawn(async move {
        task_store
            .stage_part_fixture(
                &task_upload,
                1,
                "failpoint-1",
                body(b"must not be written".to_vec()),
                ChecksumSet::none(),
                1024,
                None,
            )
            .await
    });

    let panic = task.await.expect_err("the armed failpoint must panic");
    assert!(panic.is_panic());
    fail::remove("blob_after_multipart_session_dir");

    let session = root
        .path()
        .join(".staging")
        .join("multipart")
        .join(upload.as_str());
    assert!(session.is_dir());
    assert_eq!(std::fs::read_dir(session).unwrap().count(), 0);
}

/// Two encrypted parts assembled with their matching per-part DEKs reproduce the plaintext concat
/// byte-for-byte, and the object ETag is the plaintext MD5. Fails before this change: `stage_part`
/// had no `encryption` param and `assemble_into` never decrypted a part.
#[tokio::test]
async fn stage_part_encrypted_roundtrips_via_assemble() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let dek1 = [7u8; 32];
    let dek2 = [9u8; 32];
    let plain1 = vec![b'A'; 6 * 1024 * 1024];
    let plain2 = b"tail-bytes".to_vec();
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "encrypted-roundtrip-1",
            body(plain1.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some(dek1.into()),
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "encrypted-roundtrip-2",
            body(plain2.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some(dek2.into()),
        )
        .await
        .unwrap();
    let refs = vec![part_ref(1, &p1, Some(dek1)), part_ref(2, &p2, Some(dek2))];
    let assembled = store
        .assemble_fixture(&b, &refs, opts(None, "application/octet-stream"))
        .await
        .unwrap();
    let mut expected = plain1.clone();
    expected.extend_from_slice(&plain2);
    assert_eq!(assembled.size_logical, expected.len() as u64);
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        expected
    );
    // ETag/MD5 basis stays the PLAINTEXT digest (unchanged by per-part encryption): it matches the
    // same concatenated bytes staged as a single plaintext object.
    let single = store
        .stage_fixture(
            &b,
            body(expected.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(assembled.md5_hex, single.md5_hex);
}

/// A staged encrypted part is a `VERSION_ENCRYPTED` CRNB container on disk, and it cannot be opened
/// without the DEK — proving nothing plaintext is written. Fails before: parts were staged plaintext.
#[tokio::test]
async fn staged_part_file_is_ciphertext() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let upload = UploadId::generate();
    let dek = [3u8; 32];
    let plain = vec![b'Z'; 4096];
    let p = store
        .stage_part_fixture(
            &upload,
            1,
            "wrong-key-1",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some(dek.into()),
        )
        .await
        .unwrap();
    let raw = raw_blob_bytes(dir.path(), &p.storage_path);
    // The CRNB trailer is 34 bytes: magic(4) + version(1) at offset 4. Current authenticated
    // encrypted containers are version 3.
    let ver = raw[raw.len() - 34 + 4];
    assert_eq!(ver, 3, "staged part trailer must be VERSION_ENCRYPTED");
    // A known plaintext run is absent from the on-disk ciphertext.
    assert!(
        raw.windows(16).all(|w| w != [b'Z'; 16]),
        "plaintext run leaked into the staged part file"
    );
    // The container refuses to open without a DEK (fails closed).
    let f = std::fs::File::open(dir.path().join(p.storage_path.as_str())).unwrap();
    assert!(
        cairn_blob::compress::CompressedReader::open_with_dek(
            f,
            BlobCipher::KnownPlaintext,
            &CompressionDescriptor::Uncompressed,
            plain.len() as u64,
        )
        .is_err()
    );
}

/// Identical plaintext staged as two parts under two independent random DEKs yields DIFFERENT
/// block-0 ciphertext on disk — the nonce-reuse-catastrophe guard (block_index restarts at 0 per
/// blob, so distinct keys are what keep `(key, nonce)` unique). Also covers the re-upload case: the
/// same part number staged twice under fresh keys must differ. Fails under a shared-key strategy.
#[tokio::test]
async fn two_identical_parts_differ_in_block0_ciphertext() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let upload = UploadId::generate();
    let plain = vec![b'Q'; 4096];
    let a = store
        .stage_part_fixture(
            &upload,
            1,
            "missing-dek-1",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([1u8; 32].into()),
        )
        .await
        .unwrap();
    let bpart = store
        .stage_part_fixture(
            &upload,
            2,
            "plain-part-2",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([2u8; 32].into()),
        )
        .await
        .unwrap();
    let ra = raw_blob_bytes(dir.path(), &a.storage_path);
    let rb = raw_blob_bytes(dir.path(), &bpart.storage_path);
    assert_ne!(
        ra[..16],
        rb[..16],
        "identical plaintext must differ in block-0 ciphertext"
    );

    // Re-upload variant: the same part number staged twice under fresh keys must also differ.
    let first = store
        .stage_part_fixture(
            &upload,
            3,
            "encrypted-part-3",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([4u8; 32].into()),
        )
        .await
        .unwrap();
    let second = store
        .stage_part_fixture(
            &upload,
            3,
            "replacement-part-3",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([5u8; 32].into()),
        )
        .await
        .unwrap();
    let rf = raw_blob_bytes(dir.path(), &first.storage_path);
    let rs = raw_blob_bytes(dir.path(), &second.storage_path);
    assert_ne!(
        rf[..16],
        rs[..16],
        "re-uploaded staging must differ in block-0 ciphertext"
    );
}

/// Assembling an encrypted part with the WRONG DEK fails GCM auth → `BlobError::Corruption`, and no
/// orphan tmp is left in `.staging`. Fails-closed: never plaintext/zeros/partial.
#[tokio::test]
async fn assemble_wrong_part_dek_is_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let plain = vec![b'W'; 6 * 1024 * 1024];
    let p = store
        .stage_part_fixture(
            &upload,
            1,
            "tamper-1",
            body(plain.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([1u8; 32].into()),
        )
        .await
        .unwrap();
    // Assemble with a DIFFERENT key than the part was staged under.
    let refs = vec![part_ref(1, &p, Some([2u8; 32]))];
    let err = store
        .assemble_fixture(&b, &refs, opts(None, "application/octet-stream"))
        .await;
    assert!(
        matches!(err, Err(BlobError::Corruption(_))),
        "wrong part DEK must be Corruption"
    );
    // The failed assembled output remains covered by its admitted intent.
    let staging = dir.path().join(".staging");
    let leaked: Vec<_> = std::fs::read_dir(&staging)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert_eq!(
        leaked.len(),
        1,
        "failed assembly retains its admitted artifact"
    );
}

/// Encrypted parts are physically larger on disk than their plaintext (per-block GCM tag + index +
/// trailer), but `assemble` preallocates from the parts' LOGICAL sizes; the committed object still
/// reads back byte-exact with `size_logical == Σ plaintext`.
#[tokio::test]
async fn preallocation_holds_for_encrypted_parts() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let upload = UploadId::generate();
    let plain1 = vec![b'M'; 6 * 1024 * 1024];
    let plain2 = vec![b'N'; 5 * 1024 * 1024];
    let p1 = store
        .stage_part_fixture(
            &upload,
            1,
            "mixed-1",
            body(plain1.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([1u8; 32].into()),
        )
        .await
        .unwrap();
    let p2 = store
        .stage_part_fixture(
            &upload,
            2,
            "mixed-2",
            body(plain2.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some([2u8; 32].into()),
        )
        .await
        .unwrap();
    // The staged part file is larger than the plaintext (GCM overhead).
    assert!(raw_blob_bytes(dir.path(), &p1.storage_path).len() > plain1.len());
    let refs = vec![
        part_ref(1, &p1, Some([1u8; 32])),
        part_ref(2, &p2, Some([2u8; 32])),
    ];
    let assembled = store
        .assemble_fixture(&b, &refs, opts(None, "application/octet-stream"))
        .await
        .unwrap();
    let mut expected = plain1.clone();
    expected.extend_from_slice(&plain2);
    assert_eq!(assembled.size_logical, expected.len() as u64);
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        expected
    );
}

/// The MD5/checksum basis is the PLAINTEXT, computed BEFORE the encrypt transform, at BOTH the
/// `stage_part` (per-part) and `assemble` (whole-object) seams. Staging identical plaintext with a DEK
/// yields the SAME per-part CRC32 (and MD5) as staging it in the clear — even though the DEK path writes
/// a ciphertext CRNB container to disk. And `assemble` over the encrypted parts (decrypt-on-read)
/// recomputes the SAME whole-object CRC64NVME as `assemble` over the plaintext parts. A refactor that
/// hashed ciphertext would silently break SDK download integrity for every encrypted-bucket object.
#[tokio::test]
async fn stage_part_checksum_and_assemble_checksum_are_over_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let dek1 = [0x41u8; 32];
    let dek2 = [0x42u8; 32];
    let plain1 = vec![b'a'; 6 * 1024 * 1024];
    let plain2 = b"the-tail".to_vec();

    // --- per-part: encrypted staging computes the SAME CRC32 (and MD5) as plaintext staging ---
    let enc_upload = UploadId::generate();
    let plain_upload = UploadId::generate();
    let enc_p1 = store
        .stage_part_fixture(
            &enc_upload,
            1,
            "parity-encrypted-1",
            body(plain1.clone()),
            ChecksumSet(vec![ChecksumAlgorithm::Crc32]),
            1 << 30,
            Some(dek1.into()),
        )
        .await
        .unwrap();
    let plain_p1 = store
        .stage_part_fixture(
            &plain_upload,
            1,
            "parity-plain-1",
            body(plain1.clone()),
            ChecksumSet(vec![ChecksumAlgorithm::Crc32]),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    // The DEK path really did write a ciphertext CRNB container (VERSION_ENCRYPTED trailer)...
    let enc_raw = raw_blob_bytes(dir.path(), &enc_p1.storage_path);
    assert_eq!(
        enc_raw[enc_raw.len() - 34 + 4],
        3,
        "the encrypted part is ciphertext on disk"
    );
    // ...yet its per-part CRC32 and MD5 are byte-identical to the plaintext staging.
    assert!(!enc_p1.checksums.is_empty());
    assert_eq!(
        enc_p1.checksums, plain_p1.checksums,
        "per-part CRC32 must be over plaintext, identical encrypted vs plaintext"
    );
    assert_eq!(
        enc_p1.md5_hex, plain_p1.md5_hex,
        "per-part MD5/ETag basis must be over plaintext"
    );

    // --- whole-object: assemble over encrypted parts == assemble over plaintext parts (CRC64NVME) ---
    let enc_p2 = store
        .stage_part_fixture(
            &enc_upload,
            2,
            "parity-encrypted-2",
            body(plain2.clone()),
            ChecksumSet::none(),
            1 << 30,
            Some(dek2.into()),
        )
        .await
        .unwrap();
    let plain_p2 = store
        .stage_part_fixture(
            &plain_upload,
            2,
            "parity-plain-2",
            body(plain2.clone()),
            ChecksumSet::none(),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    let asm_opts = StageOptions {
        extra_checksums: ChecksumSet(vec![ChecksumAlgorithm::Crc64Nvme]),
        size_ceiling: 100 * 1024 * 1024,
        content_type: "application/octet-stream".to_owned(),
        ..StageOptions::default()
    };
    let enc_asm = store
        .assemble_fixture(
            &b,
            &[
                part_ref(1, &enc_p1, Some(dek1)),
                part_ref(2, &enc_p2, Some(dek2)),
            ],
            asm_opts.clone(),
        )
        .await
        .unwrap();
    let plain_asm = store
        .assemble_fixture(
            &b,
            &[part_ref(1, &plain_p1, None), part_ref(2, &plain_p2, None)],
            asm_opts,
        )
        .await
        .unwrap();
    let enc_crc = enc_asm
        .checksums
        .iter()
        .find(|c| c.algorithm == ChecksumAlgorithm::Crc64Nvme)
        .expect("crc64nvme present");
    let plain_crc = plain_asm
        .checksums
        .iter()
        .find(|c| c.algorithm == ChecksumAlgorithm::Crc64Nvme)
        .expect("crc64nvme present");
    assert_eq!(
        enc_crc.value, plain_crc.value,
        "whole-object CRC64NVME must be recomputed over plaintext (decrypt-on-read), not ciphertext"
    );
    assert_eq!(
        enc_asm.md5_hex, plain_asm.md5_hex,
        "whole-object MD5 over plaintext"
    );
    assert_eq!(enc_asm.internal_blake3, plain_asm.internal_blake3);
    let mut digest = blake3::Hasher::new();
    digest.update(&plain1);
    digest.update(&plain2);
    assert_eq!(
        enc_asm.internal_blake3,
        digest.finalize().to_hex().to_string()
    );
}

#[tokio::test]
async fn encrypted_uncompressed_blob_read_without_a_dek_is_refused() {
    // THE fail-open that shipped raw ciphertext to replication mirrors. Framing is decided from the
    // DEK *argument* (`is_container = dek.is_some() || compressed`), and staging records only the
    // LOGICAL compression — so an encrypted-but-uncompressed blob is `Uncompressed`, and a reader
    // that passes `dek: None` never parses the CRNB container: `logical_len` becomes the file
    // length and the ciphertext streams out as if it were the body. Compression is off by default,
    // so this was the DEFAULT configuration. The trailer cross-check now refuses.
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let dek = [42u8; 32];
    let plaintext = b"the quick brown fox jumps over the lazy dog".to_vec();

    // Compression explicitly OFF: the descriptor is `Uncompressed` even though the file on disk is
    // an encrypted CRNB container.
    let staged = store
        .stage_fixture(
            &b,
            body(plaintext.clone()),
            opts_encrypted(None, "application/octet-stream", dek),
        )
        .await
        .unwrap();
    assert!(
        matches!(staged.compression, CompressionDescriptor::Uncompressed),
        "an encrypted-but-uncompressed blob records Uncompressed — the premise of the bug"
    );

    let err = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .expect_err("reading an encrypted blob with no DEK must fail, not stream ciphertext");
    assert!(
        matches!(&err, BlobError::Corruption(m) if m.contains("trusted metadata")),
        "unexpected error: {err:?}"
    );

    // The legitimate read is unaffected: with the DEK it is the plaintext, byte-for-byte.
    let handle = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::AuthenticatedV3(dek.into()),
            &staged.compression,
            staged.size_logical,
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    {
        use futures_util::StreamExt;
        let mut s = handle.body;
        while let Some(c) = s.next().await {
            out.extend_from_slice(&c.unwrap());
        }
    }
    assert_eq!(out, plaintext);
}

#[tokio::test]
async fn encrypted_compressed_blob_read_without_a_dek_stays_refused() {
    // The container is selected by the stored compression descriptor and its reader fails fast
    // because an encrypted version has no DEK.
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();
    let dek = [42u8; 32];
    let data = vec![b'a'; 64 * 1024];
    let staged = store
        .stage_fixture(
            &b,
            body(data),
            opts_encrypted(
                Some(CompressionPolicy {
                    algorithm: CompressionAlgorithm::Zstd,
                    block_size: 1 << 16,
                }),
                "text/plain",
                dek,
            ),
        )
        .await
        .unwrap();
    let err = store
        .open_raw(
            &staged.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &staged.compression,
            staged.size_logical,
        )
        .await
        .expect_err("an encrypted+compressed blob must still refuse a DEK-less read");
    assert!(
        matches!(err, BlobError::Corruption(_)),
        "unexpected: {err:?}"
    );
}

#[tokio::test]
async fn plaintext_object_containing_a_complete_encrypted_blob_round_trips() {
    // Arbitrary S3 object bytes may themselves be a complete CRNB file — for example, when an
    // operator backs up CAIRN_DATA_DIR into a bucket. Framing comes from authoritative metadata,
    // not body sniffing, so this plaintext object remains byte-for-byte readable.
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();

    // Produce a real encrypted blob file, then read its raw bytes off disk.
    let victim = store
        .stage_fixture(
            &b,
            body(b"the original secret".to_vec()),
            opts_encrypted(None, "application/octet-stream", [7u8; 32]),
        )
        .await
        .unwrap();
    let raw = tokio::fs::read(dir.path().join(victim.storage_path.as_str()))
        .await
        .expect("read the encrypted blob file back");

    assert_eq!(store.plaintext_length_mismatch_total(), 0);

    // PUT those bytes as an ordinary, UNENCRYPTED object — the backup workflow.
    let backup = store
        .stage_fixture(
            &b,
            body(raw.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert!(matches!(
        backup.compression,
        CompressionDescriptor::Uncompressed
    ));

    let round_trip = read_all_dek(
        &store,
        &backup.storage_path,
        None,
        None,
        &backup.compression,
        backup.size_logical,
    )
    .await
    .expect("metadata-declared plaintext CRNB bytes must remain ordinary object bytes");
    assert_eq!(round_trip, raw);
    assert_eq!(
        store.plaintext_length_mismatch_total(),
        0,
        "content sniffing must not classify legitimate plaintext bytes"
    );

    let on_disk = tokio::fs::read(dir.path().join(backup.storage_path.as_str()))
        .await
        .unwrap();
    assert_eq!(on_disk, raw, "the object's bytes are intact on disk");
}

/// `probe` on the real store answers PRESENCE + physical framing WITHOUT a DEK and never decrypts:
/// a well-formed ENCRYPTED, uncompressed blob probes `Ok` (present) — NOT the fail-closed
/// `Corruption` that `open_raw(KnownPlaintext)` returns for the same blob — a plaintext blob's
/// physical length is its byte length, and a missing path is `NotFound`. This mirrors the
/// double's `probe_reports_presence_without_a_dek` against `LocalBlobStore`, and is the seam the
/// integrity `--repair` pass uses instead of a DEK-less `open`.
#[tokio::test]
async fn probe_reports_presence_on_the_real_store_without_a_dek() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let b = BucketName::parse("bkt").unwrap();

    // A plaintext, uncompressed blob: present, physical length == plaintext length.
    let plain = store
        .stage_fixture(&b, body(b"twelve bytes".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let p = store.probe(&plain.storage_path).await.unwrap();
    assert_eq!(p.physical_len, 12);

    // An encrypted-but-uncompressed blob: `open_raw(KnownPlaintext)` fails closed, but `probe`
    // reports it PRESENT without any DEK — presence is not decryptability.
    let dek = [42u8; 32];
    let enc = store
        .stage_fixture(
            &b,
            body(b"top secret payload".to_vec()),
            opts_encrypted(None, "application/octet-stream", dek),
        )
        .await
        .unwrap();
    assert!(matches!(
        enc.compression,
        CompressionDescriptor::Uncompressed
    ));
    store
        .open_raw(
            &enc.storage_path,
            None,
            BlobCipher::KnownPlaintext,
            &enc.compression,
            enc.size_logical,
        )
        .await
        .expect_err("a KnownPlaintext read of an encrypted blob must fail closed");
    store
        .probe(&enc.storage_path)
        .await
        .expect("but probe must report the encrypted blob present, without a DEK");

    // A missing path is NotFound (the dangling-row case repair deletes).
    let missing = StoragePath::from_string(format!("{}/does-not-exist", b.as_str()));
    assert!(matches!(
        store.probe(&missing).await,
        Err(BlobError::NotFound)
    ));
}

/// Unequal plaintext parts around an encrypted part must never copy bytes remaining from the
/// previous read buffer. Also exercise the final partial read across compression block boundaries.
#[tokio::test]
async fn assemble_mixed_parts_reuses_buffer_without_stale_tail_bytes() {
    use aes_gcm::aead::{KeyInit, OsRng};
    use futures_util::StreamExt;
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("mixed-parts").unwrap();
    let upload = UploadId::generate();
    let part_key: [u8; 32] = aes_gcm::Aes256Gcm::generate_key(&mut OsRng).into();
    let object_key: [u8; 32] = aes_gcm::Aes256Gcm::generate_key(&mut OsRng).into();
    let mut expected = Vec::new();
    let mut refs = Vec::new();
    for (i, len) in [131_075, 65_537, 3, 65_536, 1].into_iter().enumerate() {
        let bytes = vec![b'A' + u8::try_from(i).unwrap(); len];
        expected.extend_from_slice(&bytes);
        let dek = (i == 1).then_some(part_key);
        let number = u16::try_from(i + 1).unwrap();
        let part = store
            .stage_part_fixture(
                &upload,
                number,
                &format!("mixed-{i}"),
                body(bytes),
                ChecksumSet::none(),
                1 << 20,
                dek.map(Into::into),
            )
            .await
            .unwrap();
        refs.push(part_ref(number, &part, dek));
    }
    for encrypted in [false, true] {
        let mut options = opts(
            Some(CompressionPolicy {
                algorithm: CompressionAlgorithm::Zstd,
                block_size: 64 * 1024,
            }),
            "text/plain",
        );
        options.extra_checksums = ChecksumSet(vec![ChecksumAlgorithm::Crc64Nvme]);
        options.encryption = encrypted.then_some(object_key.into());
        let assembled = store
            .assemble_fixture(&bucket, &refs, options.clone())
            .await
            .unwrap();
        let single = store
            .stage_fixture(&bucket, body(expected.clone()), options)
            .await
            .unwrap();
        assert_eq!(assembled.size_logical, expected.len() as u64);
        assert_eq!(assembled.md5_hex, single.md5_hex);
        assert_eq!(assembled.internal_blake3, single.internal_blake3);
        assert_eq!(assembled.checksums, single.checksums);
        let cipher = if encrypted {
            BlobCipher::AuthenticatedV3(object_key.into())
        } else {
            BlobCipher::KnownPlaintext
        };
        for range in [
            None,
            Some(ByteRange {
                offset: 131_073,
                length: 65_544,
            }),
        ] {
            let mut read = store
                .open_raw(
                    &assembled.storage_path,
                    range,
                    cipher.clone(),
                    &assembled.compression,
                    assembled.size_logical,
                )
                .await
                .unwrap()
                .body;
            let mut actual = Vec::new();
            while let Some(chunk) = read.next().await {
                actual.extend_from_slice(&chunk.unwrap());
            }
            let wanted = range.map_or(expected.as_slice(), |r| {
                &expected[r.offset as usize..(r.offset + r.length) as usize]
            });
            assert_eq!(actual, wanted);
        }
        let stages: Vec<_> = store
            .drain_multipart_timings()
            .into_iter()
            .map(|s| s.stage)
            .collect();
        assert_eq!(
            stages,
            vec![
                cairn_blob::MultipartStage::PermitWait,
                cairn_blob::MultipartStage::Assembly,
                cairn_blob::MultipartStage::Durability
            ]
        );
    }
}

#[tokio::test]
async fn missing_part_records_assembly_failure_and_retains_admitted_tmp() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("missing-part").unwrap();
    let refs = [PartRef {
        part_number: 1,
        storage_path: StoragePath::from_string(format!(
            ".staging/multipart/{}/00001-attempt",
            UploadId::generate()
        )),
        size: 7,
        cipher: BlobCipher::KnownPlaintext,
    }];
    assert!(matches!(
        store
            .assemble_fixture(&bucket, &refs, opts(None, "text/plain"))
            .await,
        Err(BlobError::NotFound)
    ));
    let stages: Vec<_> = store
        .drain_multipart_timings()
        .into_iter()
        .map(|s| s.stage)
        .collect();
    assert_eq!(
        stages,
        vec![
            cairn_blob::MultipartStage::PermitWait,
            cairn_blob::MultipartStage::Assembly
        ]
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join(bucket.as_str()))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join(".staging"))
            .unwrap()
            .filter(|entry| entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp"))
            .count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn reconcile_preserves_flat_and_nested_reads_and_prunes_empty_leaves() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("mixed-layout").unwrap();
    let flat = store
        .stage_fixture(&bucket, body(b"flat".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let mut nested = store
        .stage_fixture(
            &bucket,
            body(vec![b'n'; 8192]),
            opts(Some(CompressionPolicy::default()), "text/plain"),
        )
        .await
        .unwrap();
    let id = nested
        .storage_path
        .as_str()
        .rsplit('/')
        .next()
        .unwrap()
        .to_owned();
    let leaf = &id[..2];
    let nested_path = StoragePath::from_string(format!("{bucket}/{leaf}/{id}"));
    std::fs::create_dir(root.path().join(bucket.as_str()).join(leaf)).unwrap();
    std::fs::rename(
        root.path().join(nested.storage_path.as_str()),
        root.path().join(nested_path.as_str()),
    )
    .unwrap();
    nested.storage_path = nested_path;
    // A separate leaf contains only an orphan and must be pruned along with its durable parent change.
    let orphan_leaf = if leaf == "00" { "01" } else { "00" };
    let orphan_dir = root.path().join(bucket.as_str()).join(orphan_leaf);
    std::fs::create_dir(&orphan_dir).unwrap();
    std::fs::write(
        orphan_dir.join(format!("{orphan_leaf}{}", "f".repeat(30))),
        b"orphan",
    )
    .unwrap();
    let oracle = SetReconcileOracle {
        live_paths: [
            flat.storage_path.as_str().to_owned(),
            nested.storage_path.as_str().to_owned(),
        ]
        .into_iter()
        .collect(),
        live_uploads: Default::default(),
        live_multipart_paths: Default::default(),
    };
    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                batch_size: 1,
                parallelism: 2,
                staging_safety_margin_secs: 0,
            },
        )
        .await
        .unwrap();
    assert_eq!(report.blobs_scanned, 3);
    assert_eq!(report.orphans_reclaimed, 1);
    assert_eq!(report.dirs_pruned, 1);
    assert_eq!(report.errors, 0);
    assert!(!orphan_dir.exists());
    assert_eq!(
        read_all(
            &store,
            &flat.storage_path,
            None,
            &flat.compression,
            flat.size_logical
        )
        .await,
        b"flat"
    );
    assert_eq!(
        read_all(
            &store,
            &nested.storage_path,
            None,
            &nested.compression,
            nested.size_logical
        )
        .await,
        vec![b'n'; 8192]
    );
    let fresh = store
        .stage_fixture(
            &bucket,
            body(b"still flat".to_vec()),
            opts(None, "text/plain"),
        )
        .await
        .unwrap();
    assert_eq!(fresh.storage_path.as_str().split('/').count(), 2);
}

fn metadata_seed(
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    row_id: &str,
) -> cairn_types::storage::ObjectMetadataSeed {
    cairn_types::storage::ObjectMetadataSeed {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version_id.clone(),
        etag: None,
        row_id: row_id.to_owned(),
        is_delete_marker: false,
        multipart_parts: None,
        content_type: "text/plain".to_owned(),
        content_encoding: None,
        cache_control: Some("max-age=60".to_owned()),
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_class: StorageClass::Standard,
        owner_id: UserId("owner".to_owned()),
        user_metadata: vec![("colour".to_owned(), "blue".to_owned())],
        acl: None,
        stored_checksums: ChecksumSet::none(),
        checksums: None,
        sse_descriptor: None,
        created_at: Timestamp(10),
        updated_at: Timestamp(11),
        tags: vec![("team".to_owned(), "storage".to_owned())],
        lock_intent: ExplicitObjectLockIntent::default(),
    }
}

#[tokio::test]
async fn plaintext_object_carries_its_record_in_an_inline_trailer() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("metadata-bucket").unwrap();
    let key = ObjectKey::parse("dir/object").unwrap();
    let version = VersionId::null();
    let seed = metadata_seed(&bucket, &key, &version, &"a".repeat(32));
    let staged = store
        .stage_fixture(
            &bucket,
            body(b"sidecar bytes".to_vec()),
            StageOptions {
                metadata_seed: Some(seed.clone()),
                ..opts(None, "text/plain")
            },
        )
        .await
        .unwrap();
    // A plaintext object is one file: the record rides in a trailer after the payload, so no
    // separate metadata file exists.
    let metadata = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    assert!(
        !dir.path().join(metadata.as_str()).exists(),
        "plaintext objects must not write a sidecar"
    );
    let bytes = std::fs::read(dir.path().join(staged.storage_path.as_str())).unwrap();
    let (record, payload_len) =
        cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&bytes)
            .unwrap()
            .expect("plaintext object ends with the inline trailer");
    assert_eq!(payload_len, staged.size_logical);
    assert_eq!(
        record.format_version,
        cairn_types::storage::OBJECT_METADATA_V3_FORMAT_VERSION
    );
    assert_eq!(record.bucket, bucket);
    assert_eq!(record.key, key);
    assert_eq!(record.version_id, version);
    assert_eq!(record.row_id, seed.row_id);
    assert_eq!(record.storage_path, staged.storage_path);
    assert_eq!(record.size_logical, staged.size_logical);
    assert_eq!(record.size_physical, staged.size_physical);
    assert_eq!(record.etag, staged.etag);
    assert!(record.is_staged(), "initial staged metadata is uncommitted");
    assert_eq!(record.internal_blake3, Some(staged.internal_blake3.clone()));
    assert_eq!(record.internal_sha256, None);
    assert_eq!(record.cache_control.as_deref(), Some("max-age=60"));
    assert_eq!(record.user_metadata, seed.user_metadata);
    assert_eq!(record.tags, seed.tags);
    assert_eq!(record.created_at, Timestamp(10));
    assert_eq!(record.updated_at, Timestamp(11));
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical
        )
        .await,
        b"sidecar bytes"
    );
}

#[tokio::test]
async fn assembly_with_an_explicit_etag_skips_the_unused_full_object_md5() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("assembly-etag").unwrap();
    let key = ObjectKey::parse("assembled").unwrap();
    let version = VersionId::null();
    let upload = UploadId::generate();
    let part1 = store
        .stage_part_fixture(
            &upload,
            1,
            "part-1",
            body(b"hello".to_vec()),
            ChecksumSet::none(),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    let part2 = store
        .stage_part_fixture(
            &upload,
            3,
            "part-3",
            body(b" world".to_vec()),
            ChecksumSet::none(),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    let mut seed = metadata_seed(&bucket, &key, &version, &"e".repeat(32));
    let composite = "0123456789abcdef0123456789abcdef-2".to_owned();
    seed.etag = Some(ETag::from_string(composite.clone()));
    seed.multipart_parts = Some(vec![
        cairn_types::object::MultipartPartRecord {
            part_number: 1,
            size: 5,
        },
        cairn_types::object::MultipartPartRecord {
            part_number: 3,
            size: 6,
        },
    ]);
    let assembled = store
        .assemble_fixture(
            &bucket,
            &[part_ref(1, &part1, None), part_ref(3, &part2, None)],
            StageOptions {
                metadata_seed: Some(seed),
                ..opts(None, "text/plain")
            },
        )
        .await
        .unwrap();
    assert_eq!(assembled.etag.as_str(), composite);
    assert_eq!(
        assembled.md5_hex, None,
        "the composite ETag is not the concatenated-bytes MD5, so that pass must be skipped"
    );
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical
        )
        .await,
        b"hello world"
    );
    let metadata = cairn_types::storage::object_metadata_path(&assembled.storage_path).unwrap();
    let record = cairn_types::storage::ObjectMetadataRecord::decode(
        &std::fs::read(dir.path().join(metadata.as_str())).unwrap(),
    )
    .unwrap();
    assert_eq!(record.etag.as_str(), composite);
    assert_eq!(
        record.format_version,
        cairn_types::storage::OBJECT_METADATA_V3_FORMAT_VERSION
    );
    assert!(record.multipart_parts.is_some());
}

/// The assembly reader hashes on its own blocking job while the staging sink writes on the
/// reactor, and recycles 256-KiB buffers across chunk and part boundaries. Unequal, unaligned part
/// sizes must still produce the exact concatenated bytes and the same internal SHA-256 a single
/// staged object records — the hash has to cover every assembled byte once, in order.
#[tokio::test]
async fn assembly_pipeline_preserves_hash_and_byte_order_across_unaligned_parts() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("assembly-pipeline").unwrap();
    let upload = UploadId::generate();
    // One byte short of, exactly, and one byte past the 256-KiB assembly read chunk, then a tiny
    // final part: every read job and the final short send cross a buffer/part boundary.
    let sizes = [262_143usize, 262_144, 262_181, 1];
    let mut expected = Vec::new();
    let mut refs = Vec::new();
    for (index, len) in sizes.into_iter().enumerate() {
        let bytes: Vec<u8> = (0..len).map(|i| (i % 251) as u8 ^ (index as u8)).collect();
        expected.extend_from_slice(&bytes);
        let number = u16::try_from(index + 1).unwrap();
        let part = store
            .stage_part_fixture(
                &upload,
                number,
                &format!("pipeline-{index}"),
                body(bytes),
                ChecksumSet::none(),
                8 << 20,
                None,
            )
            .await
            .unwrap();
        refs.push(part_ref(number, &part, None));
    }
    let mut seed = metadata_seed(
        &bucket,
        &ObjectKey::parse("pipeline").unwrap(),
        &VersionId::null(),
        &"a".repeat(32),
    );
    seed.etag = Some(ETag::from_string(
        "0123456789abcdef0123456789abcdef-4".to_owned(),
    ));
    seed.multipart_parts = Some(
        refs.iter()
            .map(|part| cairn_types::object::MultipartPartRecord {
                part_number: part.part_number,
                size: part.size,
            })
            .collect(),
    );
    let assembled = store
        .assemble_fixture(
            &bucket,
            &refs,
            StageOptions {
                metadata_seed: Some(seed),
                ..opts(None, "application/octet-stream")
            },
        )
        .await
        .unwrap();
    assert_eq!(assembled.size_logical, expected.len() as u64);
    assert_eq!(assembled.md5_hex, None);
    assert_eq!(
        read_all(
            &store,
            &assembled.storage_path,
            None,
            &assembled.compression,
            assembled.size_logical,
        )
        .await,
        expected
    );
    // The same bytes staged in one pass give the authoritative plaintext BLAKE3 baseline.
    let single = store
        .stage_fixture(
            &bucket,
            body(expected.clone()),
            opts(None, "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(assembled.internal_blake3, single.internal_blake3);
    assert_eq!(assembled.internal_sha256, None);
    assert_eq!(
        assembled.etag.as_str(),
        "0123456789abcdef0123456789abcdef-4"
    );
}

/// A reader failure after some chunks already reached the staging sink (here the second part's file
/// disappears) must fail the whole assembly closed: no object is published, and the admitted
/// staging artifact is retained for its journal owner exactly like any other pre-commit failure.
#[tokio::test]
async fn assembly_mid_stream_reader_failure_aborts_without_publishing() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("assembly-mid-stream").unwrap();
    let upload = UploadId::generate();
    let first = store
        .stage_part_fixture(
            &upload,
            1,
            "mid-stream-1",
            body(vec![b'1'; 300 * 1024]),
            ChecksumSet::none(),
            8 << 20,
            None,
        )
        .await
        .unwrap();
    let second = store
        .stage_part_fixture(
            &upload,
            2,
            "mid-stream-2",
            body(vec![b'2'; 300 * 1024]),
            ChecksumSet::none(),
            8 << 20,
            None,
        )
        .await
        .unwrap();
    std::fs::remove_file(dir.path().join(second.storage_path.as_str())).unwrap();
    let refs = vec![part_ref(1, &first, None), part_ref(2, &second, None)];
    let error = store
        .assemble_fixture(&bucket, &refs, opts(None, "application/octet-stream"))
        .await;
    assert!(
        matches!(error, Err(BlobError::NotFound)),
        "a mid-stream missing part must fail the assembly: {error:?}"
    );
    let leaked: Vec<_> = std::fs::read_dir(dir.path().join(".staging"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert_eq!(
        leaked.len(),
        1,
        "a failed assembly retains its admitted artifact for the cleanup owner"
    );
}

#[tokio::test]
async fn backfill_writes_a_missing_sidecar_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("backfill-bucket").unwrap();
    let key = ObjectKey::parse("assembled.bin").unwrap();
    let staged = store
        .stage_fixture(&bucket, body(b"data".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let seed = metadata_seed(&bucket, &key, &VersionId::null(), &"f".repeat(32));
    let mut record = cairn_types::storage::ObjectMetadataRecord::from_staged(&seed, &staged);
    let permit = || {
        use cairn_types::storage::{
            PlannedStorageWrite, StorageToken, StorageWriteTarget, io::StorageIoWatch,
        };
        let generation = StorageToken::generate();
        let planned = PlannedStorageWrite::new(
            bucket.clone(),
            generation.clone(),
            StorageWriteTarget::Object {
                key: key.clone(),
                version_id: VersionId::null(),
                row_id: StorageToken::generate().as_str().to_owned(),
            },
        )
        .unwrap();
        let attempt = planned.plan().attempt.clone();
        let (_watch, lease) = StorageIoWatch::new(attempt, generation, std::sync::Arc::new(()));
        planned.into_object_permit(lease).unwrap()
    };

    assert!(
        store
            .backfill_metadata_sidecar(permit(), &staged.storage_path, &record)
            .await
            .is_err(),
        "offline backfill must refuse a staged/uncommitted record"
    );
    record.staged = false;
    assert!(
        store
            .backfill_metadata_sidecar(permit(), &staged.storage_path, &record)
            .await
            .unwrap()
    );
    let sidecar = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    let decoded = cairn_types::storage::ObjectMetadataRecord::decode(
        &std::fs::read(dir.path().join(sidecar.as_str())).unwrap(),
    )
    .unwrap();
    assert_eq!(decoded, record);
    assert!(
        !store
            .backfill_metadata_sidecar(permit(), &staged.storage_path, &record)
            .await
            .unwrap(),
        "an existing sidecar is skipped, not overwritten"
    );

    let nested = StoragePath::from_string(format!("{}/ab/{}", bucket.as_str(), "c".repeat(32)));
    assert!(
        store
            .backfill_metadata_sidecar(permit(), &nested, &record)
            .await
            .is_err(),
        "nested legacy paths need their own parent; the offline command skips them"
    );
}

fn object_permit(
    bucket: &BucketName,
    key: &ObjectKey,
    version: &VersionId,
) -> cairn_types::storage::ObjectCreationPermit {
    use cairn_types::storage::{
        PlannedStorageWrite, StorageToken, StorageWriteTarget, io::StorageIoWatch,
    };
    let generation = StorageToken::generate();
    let planned = PlannedStorageWrite::new(
        bucket.clone(),
        generation.clone(),
        StorageWriteTarget::Object {
            key: key.clone(),
            version_id: version.clone(),
            row_id: StorageToken::generate().as_str().to_owned(),
        },
    )
    .unwrap();
    let attempt = planned.plan().attempt.clone();
    let (_watch, lease) = StorageIoWatch::new(attempt, generation, std::sync::Arc::new(()));
    planned.into_object_permit(lease).unwrap()
}

#[tokio::test]
async fn replacing_a_v1_sidecar_writes_v2_without_touching_the_data_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("upgrade-bucket").unwrap();
    let key = ObjectKey::parse("assembled.bin").unwrap();
    let version = VersionId::null();
    let seed = metadata_seed(&bucket, &key, &version, &"a".repeat(32));
    let mut v2_seed = seed.clone();
    v2_seed.multipart_parts = Some(vec![cairn_types::object::MultipartPartRecord {
        part_number: 1,
        size: 4,
    }]);
    let staged = store
        .stage_fixture(&bucket, body(b"data".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let mut v1 = cairn_types::storage::ObjectMetadataRecord::from_staged(&seed, &staged);
    let mut v2 = cairn_types::storage::ObjectMetadataRecord::from_staged(&v2_seed, &staged);
    // Construct the legacy generations explicitly: the two production rows that need this
    // offline upgrade were written before BLAKE3 and carry only SHA-256.
    for record in [&mut v1, &mut v2] {
        record.staged = false;
        record.internal_blake3 = None;
        record.internal_sha256 = Some("00".repeat(32));
    }
    v1.format_version = cairn_types::storage::OBJECT_METADATA_V1_FORMAT_VERSION;
    v1.multipart_parts = None;
    v2.format_version = cairn_types::storage::OBJECT_METADATA_V2_FORMAT_VERSION;
    assert_eq!(
        v1.format_version,
        cairn_types::storage::OBJECT_METADATA_V1_FORMAT_VERSION
    );
    assert_eq!(
        v2.format_version,
        cairn_types::storage::OBJECT_METADATA_V2_FORMAT_VERSION
    );
    assert_eq!(v2.multipart_parts, v2_seed.multipart_parts);
    assert!(v1.identity_matches(&v2));

    let sidecar = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    let sidecar_abs = dir.path().join(sidecar.as_str());
    std::fs::write(&sidecar_abs, v1.encode().unwrap()).unwrap();
    let data_before = std::fs::read(dir.path().join(staged.storage_path.as_str())).unwrap();
    let entries_before = std::fs::read_dir(dir.path().join(bucket.as_str()))
        .unwrap()
        .count();

    store
        .replace_metadata_sidecar(
            object_permit(&bucket, &key, &version),
            &staged.storage_path,
            &v2,
        )
        .await
        .unwrap();

    let decoded =
        cairn_types::storage::ObjectMetadataRecord::decode(&std::fs::read(&sidecar_abs).unwrap())
            .unwrap();
    assert_eq!(
        decoded.format_version,
        cairn_types::storage::OBJECT_METADATA_V2_FORMAT_VERSION
    );
    assert_eq!(decoded.multipart_parts, v2.multipart_parts);
    assert_eq!(
        std::fs::read(dir.path().join(staged.storage_path.as_str())).unwrap(),
        data_before,
        "only the sidecar may change"
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join(bucket.as_str()))
            .unwrap()
            .count(),
        entries_before,
        "the replacement must not create a data file"
    );

    // A second replace with the now-v2 destination is refused: never silently rewrite a v2 record.
    assert!(
        store
            .replace_metadata_sidecar(
                object_permit(&bucket, &key, &version),
                &staged.storage_path,
                &v2,
            )
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(&sidecar_abs).unwrap(),
        decoded.encode().unwrap(),
        "the durable v2 record is unchanged by the refused second pass"
    );
}

#[tokio::test]
async fn replacing_a_legacy_v1_sidecar_accepts_the_v3_generation() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("upgrade-v3-bucket").unwrap();
    let key = ObjectKey::parse("assembled.bin").unwrap();
    let version = VersionId::null();
    let mut seed = metadata_seed(&bucket, &key, &version, &"d".repeat(32));
    seed.multipart_parts = Some(vec![cairn_types::object::MultipartPartRecord {
        part_number: 1,
        size: 4,
    }]);
    let staged = store
        .stage_fixture(&bucket, body(b"data".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let mut v3 = cairn_types::storage::ObjectMetadataRecord::from_staged(&seed, &staged);
    v3.staged = false;
    assert_eq!(
        v3.format_version,
        cairn_types::storage::OBJECT_METADATA_V3_FORMAT_VERSION
    );
    assert!(v3.internal_blake3.is_some());
    assert!(v3.internal_sha256.is_none());
    let mut v1 = v3.clone();
    v1.format_version = cairn_types::storage::OBJECT_METADATA_V1_FORMAT_VERSION;
    v1.multipart_parts = None;
    v1.internal_blake3 = None;
    v1.internal_sha256 = Some("00".repeat(32));
    v3.internal_sha256 = None;
    let sidecar = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    std::fs::write(dir.path().join(sidecar.as_str()), v1.encode().unwrap()).unwrap();

    store
        .replace_metadata_sidecar(
            object_permit(&bucket, &key, &version),
            &staged.storage_path,
            &v3,
        )
        .await
        .unwrap();
    let decoded = cairn_types::storage::ObjectMetadataRecord::decode(
        &std::fs::read(dir.path().join(sidecar.as_str())).unwrap(),
    )
    .unwrap();
    assert_eq!(
        decoded.format_version,
        cairn_types::storage::OBJECT_METADATA_V3_FORMAT_VERSION
    );
    assert_eq!(decoded.internal_blake3, v3.internal_blake3);
    assert_eq!(decoded.multipart_parts, v3.multipart_parts);
}

#[tokio::test]
async fn replacing_a_sidecar_refuses_a_mismatched_record_or_a_non_regular_destination() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("upgrade-refusals").unwrap();
    let key = ObjectKey::parse("assembled.bin").unwrap();
    let version = VersionId::null();
    let seed = metadata_seed(&bucket, &key, &version, &"c".repeat(32));

    let mut v2_seed = seed.clone();
    v2_seed.multipart_parts = Some(vec![cairn_types::object::MultipartPartRecord {
        part_number: 1,
        size: 4,
    }]);

    // Stage the object first, then write the v1 sidecar the upgrade is expected to replace.
    let staged = store
        .stage_fixture(&bucket, body(b"data".to_vec()), opts(None, "text/plain"))
        .await
        .unwrap();
    let mut v1 = cairn_types::storage::ObjectMetadataRecord::from_staged(&seed, &staged);
    let mut v2 = cairn_types::storage::ObjectMetadataRecord::from_staged(&v2_seed, &staged);
    v1.staged = false;
    v2.staged = false;
    let sidecar = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    let sidecar_abs = dir.path().join(sidecar.as_str());
    std::fs::write(&sidecar_abs, v1.encode().unwrap()).unwrap();

    // A v1 record cannot be "replaced" with another v1: this path exists only to add the layout.
    assert!(
        store
            .replace_metadata_sidecar(
                object_permit(&bucket, &key, &version),
                &staged.storage_path,
                &v1,
            )
            .await
            .is_err()
    );

    // A record that disagrees with the durable sidecar is refused and the file is untouched.
    let mut mismatched = v2.clone();
    mismatched.etag = ETag::from_string("different".into());
    assert!(
        store
            .replace_metadata_sidecar(
                object_permit(&bucket, &key, &version),
                &staged.storage_path,
                &mismatched,
            )
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(&sidecar_abs).unwrap(),
        v1.encode().unwrap(),
        "a refused replacement leaves the v1 record intact"
    );

    // A symlink at the destination is not a regular sidecar: refuse it and do not follow it.
    std::fs::remove_file(&sidecar_abs).unwrap();
    let outside = dir.path().join("outside");
    std::fs::write(&outside, b"not a sidecar").unwrap();
    std::os::unix::fs::symlink(&outside, &sidecar_abs).unwrap();
    assert!(
        store
            .replace_metadata_sidecar(
                object_permit(&bucket, &key, &version),
                &staged.storage_path,
                &v2,
            )
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&outside).unwrap(), b"not a sidecar");

    // A directory at the destination is refused too, and no data file appears beside it.
    std::fs::remove_file(&sidecar_abs).unwrap();
    std::fs::create_dir(&sidecar_abs).unwrap();
    assert!(
        store
            .replace_metadata_sidecar(
                object_permit(&bucket, &key, &version),
                &staged.storage_path,
                &v2,
            )
            .await
            .is_err()
    );
    assert!(sidecar_abs.is_dir());
    let entries: Vec<_> = std::fs::read_dir(dir.path().join(bucket.as_str()))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(
        entries.len(),
        2,
        "only the data file and the refused destination exist: {entries:?}"
    );
}

#[tokio::test]
async fn large_plaintext_object_is_one_inline_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("large-inline").unwrap();
    let key = ObjectKey::parse("object").unwrap();
    let version = VersionId::null();
    let payload: Vec<u8> = (0..(256 * 1024)).map(|i| (i % 251) as u8).collect();
    let staged = store
        .stage_fixture(
            &bucket,
            body(payload.clone()),
            StageOptions {
                metadata_seed: Some(metadata_seed(&bucket, &key, &version, &"d".repeat(32))),
                ..opts(None, "text/plain")
            },
        )
        .await
        .unwrap();
    // Size does not select the representation: a plaintext object is always payload plus trailer,
    // so it never pays for a second file, a second fsync, or a second directory entry.
    let metadata = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    assert!(!dir.path().join(metadata.as_str()).exists());
    let bytes = std::fs::read(dir.path().join(staged.storage_path.as_str())).unwrap();
    let (record, payload_len) =
        cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&bytes)
            .unwrap()
            .expect("large plaintext object ends with the inline trailer");
    assert_eq!(payload_len, 256 * 1024);
    assert_eq!(record.size_logical, 256 * 1024);
    assert_eq!(
        read_all(
            &store,
            &staged.storage_path,
            None,
            &staged.compression,
            staged.size_logical
        )
        .await,
        payload
    );
    let ranged = read_all(
        &store,
        &staged.storage_path,
        Some(ByteRange {
            offset: 1000,
            length: 4096,
        }),
        &staged.compression,
        staged.size_logical,
    )
    .await;
    assert_eq!(ranged, payload[1000..5096]);
}

#[tokio::test]
async fn encrypted_and_compressed_sidecar_keeps_the_descriptor_without_key_material() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("encrypted-metadata").unwrap();
    let key = ObjectKey::parse("object").unwrap();
    let version = VersionId::null();
    let dek = SecretKey32::new([0xAB; 32]);
    let descriptor = r#"{"alg":"AES256","wrapped_dek_b64":"sealed","nonce_b64":"nonce"}"#;
    let mut seed = metadata_seed(&bucket, &key, &version, &"b".repeat(32));
    seed.sse_descriptor = Some(descriptor.to_owned());
    let staged = store
        .stage_fixture(
            &bucket,
            body(vec![7; 256 * 1024]),
            StageOptions {
                encryption: Some(dek.clone()),
                metadata_seed: Some(seed),
                ..opts(Some(CompressionPolicy::default()), "text/plain")
            },
        )
        .await
        .unwrap();
    let metadata = cairn_types::storage::object_metadata_path(&staged.storage_path).unwrap();
    let bytes = std::fs::read(dir.path().join(metadata.as_str())).unwrap();
    let record = cairn_types::storage::ObjectMetadataRecord::decode(&bytes).unwrap();
    assert!(matches!(
        record.compression,
        CompressionDescriptor::Compressed { .. }
    ));
    assert_eq!(record.sse_descriptor.as_deref(), Some(descriptor));
    let json = String::from_utf8(bytes.clone()).unwrap();
    let hex_key = hex::encode([0xAB; 32]);
    let base64_key = {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode([0xAB; 32])
    };
    assert!(!json.contains(&hex_key), "raw DEK leaked as hex");
    assert!(!json.contains(&base64_key), "raw DEK leaked as base64");
    assert!(!json.contains("wrapped_dek_plaintext"));
}

#[tokio::test]
async fn metadata_only_orphan_is_reclaimed_and_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = dir.path().join("orphan-bucket");
    std::fs::create_dir(&bucket).unwrap();
    std::fs::write(bucket.join(format!("{}.meta", "c".repeat(32))), b"{}").unwrap();
    std::fs::write(
        dir.path()
            .join(format!(".staging/{}.meta.tmp", "d".repeat(32))),
        b"{}",
    )
    .unwrap();
    let report = store
        .reconcile_fixture(
            &SetReconcileOracle::default(),
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.orphans_reclaimed, 1);
    assert_eq!(report.staging_cleaned, 1);
    assert!(!bucket.exists());
    assert!(
        !dir.path()
            .join(format!(".staging/{}.meta.tmp", "d".repeat(32)))
            .exists()
    );
}

#[tokio::test]
async fn exact_cleanup_removes_data_and_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("cleanup-bucket").unwrap();
    let id = "e".repeat(32);
    let data = StoragePath::from_string(format!("{bucket}/{id}"));
    let metadata = cairn_types::storage::object_metadata_path(&data).unwrap();
    std::fs::create_dir(dir.path().join(bucket.as_str())).unwrap();
    std::fs::write(dir.path().join(data.as_str()), b"data").unwrap();
    std::fs::write(dir.path().join(metadata.as_str()), b"meta").unwrap();
    for path in [data.clone(), metadata.clone()] {
        let (cleanup, lease) = fixture_storage_cleanup(bucket.clone(), path);
        store.cleanup_storage(&cleanup, lease).await.unwrap();
    }
    assert!(!dir.path().join(data.as_str()).exists());
    assert!(!dir.path().join(metadata.as_str()).exists());
    assert!(!dir.path().join(bucket.as_str()).exists());
}

#[tokio::test]
async fn legacy_object_without_a_sidecar_still_serves() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("legacy-bucket").unwrap();
    let id = "f".repeat(32);
    let data = StoragePath::from_string(format!("{bucket}/{id}"));
    std::fs::create_dir(dir.path().join(bucket.as_str())).unwrap();
    std::fs::write(dir.path().join(data.as_str()), b"legacy bytes").unwrap();
    assert!(!dir.path().join(format!("{}.meta", data.as_str())).exists());
    assert_eq!(
        read_all(
            &store,
            &data,
            None,
            &CompressionDescriptor::Uncompressed,
            12
        )
        .await,
        b"legacy bytes"
    );
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn sidecar_failure_before_the_data_commit_leaves_no_final_name() {
    let _scenario = fail::FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("sidecar-abort-bucket").unwrap();
    let key = ObjectKey::parse("abort").unwrap();
    let version = VersionId::null();
    // The injected seam sits between the metadata sidecar and the data commit. A plaintext object
    // is one inline file with no sidecar stage, so this uses the encrypted two-file layout.
    let mut seed = metadata_seed(&bucket, &key, &version, &"4".repeat(32));
    seed.sse_descriptor =
        Some(r#"{"alg":"AES256","wrapped_dek_b64":"sealed","nonce_b64":"nonce"}"#.to_owned());
    fail::cfg("blob_after_sidecar_stage", "return").unwrap();
    let result = store
        .stage_fixture(
            &bucket,
            body(b"never committed".to_vec()),
            StageOptions {
                encryption: Some(SecretKey32::new([0x42; 32])),
                metadata_seed: Some(seed),
                ..opts(None, "text/plain")
            },
        )
        .await;
    fail::remove("blob_after_sidecar_stage");
    assert!(result.is_err(), "the injected failure must prevent an ACK");
    let bucket_dir = dir.path().join(bucket.as_str());
    assert!(
        !bucket_dir.exists() || std::fs::read_dir(&bucket_dir).unwrap().next().is_none(),
        "neither the data nor the sidecar may reach a final name"
    );
    let staging: Vec<_> = std::fs::read_dir(dir.path().join(".staging"))
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        staging.iter().any(|name| name.ends_with(".meta.tmp")),
        "the sidecar staging alias is durable evidence for recovery"
    );
    assert!(
        staging
            .iter()
            .any(|name| name.ends_with(".tmp") && !name.ends_with(".meta.tmp")),
        "the data staging alias is retained for recovery"
    );
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn crash_after_data_rename_before_metadata_rename_is_reclaimed_by_scan() {
    let _scenario = fail::FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("crash-bucket").unwrap();
    let key = ObjectKey::parse("crash").unwrap();
    let version = VersionId::null();
    let mut seed = metadata_seed(&bucket, &key, &version, &"1".repeat(32));
    // A plaintext object is one inline file and has no metadata rename to interrupt; encryption
    // keeps the separate sidecar so this window (data durable, metadata still staged) exists.
    seed.sse_descriptor =
        Some(r#"{"alg":"AES256","wrapped_dek_b64":"sealed","nonce_b64":"nonce"}"#.to_owned());
    fail::cfg("blob_after_data_rename", "return").unwrap();
    let result = store
        .stage_fixture(
            &bucket,
            body(b"durable data".to_vec()),
            StageOptions {
                encryption: Some(SecretKey32::new([0x41; 32])),
                metadata_seed: Some(seed),
                ..opts(None, "text/plain")
            },
        )
        .await;
    fail::remove("blob_after_data_rename");
    assert!(result.is_err(), "the injected crash must prevent an ACK");
    let data_name = std::fs::read_dir(dir.path().join(bucket.as_str()))
        .unwrap()
        .flatten()
        .find(|entry| entry.file_name().to_string_lossy().len() == 32)
        .expect("data was renamed before the injected crash");
    let data = StoragePath::from_string(format!(
        "{bucket}/{}",
        data_name.file_name().to_string_lossy()
    ));
    let metadata = cairn_types::storage::object_metadata_path(&data).unwrap();
    assert!(!dir.path().join(metadata.as_str()).exists());
    assert!(
        std::fs::read_dir(dir.path().join(".staging"))
            .unwrap()
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".meta.tmp")),
        "the metadata staging alias survives the crash"
    );
    let report = store
        .reconcile_fixture(
            &SetReconcileOracle::default(),
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.orphans_reclaimed, 1);
    assert_eq!(report.staging_cleaned, 1);
    assert!(!dir.path().join(data.as_str()).exists());
    assert!(!dir.path().join(metadata.as_str()).exists());
    assert!(!dir.path().join(bucket.as_str()).exists());
}

#[tokio::test]
async fn reconcile_keeps_a_live_sidecar_with_its_data_and_reclaims_an_orphan_pair() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
        .await
        .unwrap();
    let bucket = BucketName::parse("paired-bucket").unwrap();
    let key = ObjectKey::parse("object").unwrap();
    let version = VersionId::null();
    // Encryption keeps the separate sidecar (its container trailer must stay last), so this pair
    // exercises the data+metadata two-file layout that reconcile must pair and reclaim.
    let keep = store
        .stage_fixture(
            &bucket,
            body(b"keep".to_vec()),
            StageOptions {
                encryption: Some(SecretKey32::new([0x11; 32])),
                metadata_seed: Some(metadata_seed(&bucket, &key, &version, &"2".repeat(32))),
                ..opts(None, "text/plain")
            },
        )
        .await
        .unwrap();
    let orphan = store
        .stage_fixture(
            &bucket,
            body(b"orphan".to_vec()),
            StageOptions {
                encryption: Some(SecretKey32::new([0x22; 32])),
                metadata_seed: Some(metadata_seed(&bucket, &key, &version, &"3".repeat(32))),
                ..opts(None, "text/plain")
            },
        )
        .await
        .unwrap();
    let keep_metadata =
        cairn_types::storage::object_metadata_path(&keep.storage_path).expect("keep sidecar");
    let orphan_metadata =
        cairn_types::storage::object_metadata_path(&orphan.storage_path).expect("orphan sidecar");
    assert!(dir.path().join(keep_metadata.as_str()).exists());
    assert!(dir.path().join(orphan_metadata.as_str()).exists());
    let mut live = std::collections::HashSet::new();
    live.insert(keep.storage_path.as_str().to_owned());
    let oracle = SetReconcileOracle {
        live_paths: live,
        live_uploads: Default::default(),
        live_multipart_paths: Default::default(),
    };
    let report = store
        .reconcile_fixture(
            &oracle,
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.blobs_scanned, 4);
    assert_eq!(report.orphans_reclaimed, 2);
    assert!(dir.path().join(keep.storage_path.as_str()).exists());
    assert!(dir.path().join(keep_metadata.as_str()).exists());
    assert!(!dir.path().join(orphan.storage_path.as_str()).exists());
    assert!(!dir.path().join(orphan_metadata.as_str()).exists());
}
