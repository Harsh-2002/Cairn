//! The admitted staging writer. Failed or cancelled writes retain their exact journal-owned
//! names; only the retained recovery consumer can turn quiescence into physical cleanup.

use crate::io_err;
use crate::namespace::AnchoredPath;
use crate::owned_file::{FileOwner, OwnedFile};
use crate::timing::{ObjectWriteStage, ObjectWriteTimings};
use cairn_types::{error::BlobError, storage::io::StorageIoLease};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncWriteExt, BufWriter};

const STAGING_WRITE_BUF: usize = 256 * 1024;

/// KEEP_SIZE reserves the declared input length even when compression writes fewer bytes. Trim
/// only to the flushed descriptor's actual EOF, before the durability barrier (ARCH 8.2). This
/// is mandatory finalization, not a best-effort placement hint; errors must prevent publication.
fn sync_staged(file: &std::fs::File, prealloc: Option<u64>) -> std::io::Result<()> {
    if let Some(reserved) = prealloc {
        let len = file.metadata()?.len();
        if len < reserved {
            file.set_len(len)?;
        }
    }
    file.sync_data()
}

pub(crate) enum Staging {
    Tokio {
        writer: BufWriter<OwnedFile>,
        staging: AnchoredPath,
        /// Declared ceiling used by finalization to trim any remaining preallocation past EOF.
        release_len: Option<u64>,
        /// Clamped declared length eligible for incremental placement hints, and how much has
        /// actually been placed. The header is untrusted, so no blocks are reserved before bytes
        /// arrive and the reservation only tracks actual bytes (PR-02).
        prealloc_target: Option<u64>,
        prealloc_reserved: u64,
        written: u64,
    },
    #[cfg(feature = "io-uring")]
    Uring(crate::uring::UringStaging),
}

impl Staging {
    pub(crate) async fn create(
        staging: AnchoredPath,
        use_uring: bool,
        prealloc: Option<u64>,
        lease: StorageIoLease,
    ) -> Result<Self, BlobError> {
        if use_uring {
            #[cfg(feature = "io-uring")]
            {
                return Ok(Self::Uring(
                    crate::uring::UringStaging::create(staging, lease).await?,
                ));
            }
        }
        let hint_len = prealloc.filter(|&n| n >= crate::raw_io::HINT_THRESHOLD);
        // Finalization must still trim any reservation; an absent/small hint needs no trim.
        let release_len = hint_len;
        let path = staging.clone();
        let operation = lease.try_child()?;
        let owner = tokio::task::spawn_blocking(move || {
            let _operation = operation;
            let file = path.create_new().map_err(io_err)?;
            Ok::<_, BlobError>(FileOwner::new(file, lease))
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))??;
        Ok(Self::Tokio {
            writer: BufWriter::with_capacity(STAGING_WRITE_BUF, OwnedFile::new(owner)),
            staging,
            release_len,
            prealloc_target: hint_len,
            prealloc_reserved: 0,
            written: 0,
        })
    }

    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<(), BlobError> {
        match self {
            Self::Tokio {
                writer,
                prealloc_target,
                prealloc_reserved,
                written,
                ..
            } => {
                writer.write_all(bytes).await.map_err(io_err)?;
                *written = written.saturating_add(bytes.len() as u64);
                // Reserve blocks incrementally, bounded by twice the bytes actually written and
                // never before the hint threshold. A header-only slow PUT therefore holds no
                // preallocated blocks, and a legitimate large write still gets contiguous
                // placement ahead of its stream instead of waiting for post-ENOSPC growth.
                if let Some(target) = *prealloc_target
                    && *written >= crate::raw_io::HINT_THRESHOLD
                {
                    let want = written
                        .saturating_mul(2)
                        .max(crate::raw_io::HINT_THRESHOLD)
                        .min(target);
                    if want > *prealloc_reserved {
                        let extension = want;
                        // Best-effort placement hint: a filesystem that rejects fallocate must
                        // never fail the write; actual writes still surface ENOSPC.
                        let _ = writer
                            .get_ref()
                            .owner
                            .run(move |file| {
                                crate::raw_io::preallocate_sequential(file, extension);
                                Ok(())
                            })
                            .await;
                        *prealloc_reserved = want;
                    }
                }
                Ok(())
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(writer) => writer.write_all(bytes).await,
        }
    }

    /// Run one retained blocking operation against the staging file's descriptor.
    ///
    /// Plaintext reflink placement needs the destination descriptor so the filesystem can share
    /// part extents into it. Only the default `tokio` backend exposes one; the io_uring backend and
    /// a writer with a queued physical write are rejected, so the caller falls back to the
    /// streaming pipeline. The operation owns a child lease through actual completion, exactly
    /// like every other queued blocking file job.
    pub(crate) async fn run_file_op<T, F>(&self, operation: F) -> Result<T, BlobError>
    where
        T: Send + 'static,
        F: FnOnce(&std::fs::File) -> Result<T, BlobError> + Send + 'static,
    {
        match self {
            Self::Tokio { writer, .. } => {
                if writer.get_ref().has_pending_write() {
                    return Err(BlobError::Io(
                        "staging file still has a queued physical write".into(),
                    ));
                }
                if !writer.buffer().is_empty() {
                    return Err(BlobError::Io(
                        "staging file has buffered bytes; reflink placement requires an empty sink"
                            .into(),
                    ));
                }
                writer
                    .get_ref()
                    .owner
                    .run(move |file| Ok::<_, std::io::Error>(operation(file)))
                    .await
                    .map_err(io_err)?
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(_) => Err(BlobError::Io(
                "reflink placement requires the default staging backend".into(),
            )),
        }
    }

    /// File sync precedes the exclusive rename. The caller then synchronizes the exact destination
    /// directory through the shared coalescer before reporting the blob durable (ARCH 8.2).
    pub(crate) async fn commit(self, destination: &AnchoredPath) -> Result<(), BlobError> {
        self.commit_inner(destination, false, None).await
    }

    /// Atomically replace an existing destination for offline maintenance (the v1 → current sidecar
    /// upgrade). Live publication always uses [`Self::commit`], whose rename refuses to replace.
    pub(crate) async fn commit_replacing(
        self,
        destination: &AnchoredPath,
    ) -> Result<(), BlobError> {
        self.commit_inner(destination, true, None).await
    }

    pub(crate) async fn commit_sampled(
        self,
        destination: &AnchoredPath,
        timing: Option<Arc<ObjectWriteTimings>>,
    ) -> Result<(), BlobError> {
        self.commit_inner(destination, false, timing).await
    }

    async fn commit_inner(
        self,
        destination: &AnchoredPath,
        replace: bool,
        timing: Option<Arc<ObjectWriteTimings>>,
    ) -> Result<(), BlobError> {
        match self {
            Self::Tokio {
                mut writer,
                staging,
                release_len,
                ..
            } => {
                {
                    let flush_timer = timing
                        .as_ref()
                        .map(|timing| timing.start(ObjectWriteStage::FinalizeFlush));
                    writer.flush().await.map_err(io_err)?;
                    if let Some(timer) = flush_timer {
                        timer.complete();
                    }
                }
                let owner = writer.into_inner().into_owner().map_err(io_err)?;
                let destination = destination.clone();
                let queued_at = timing.as_ref().map(|_| Instant::now());
                owner
                    .run(move |file| {
                        if let (Some(timing), Some(queued_at)) = (&timing, queued_at) {
                            timing.record_elapsed(
                                ObjectWriteStage::FinalizeQueue,
                                queued_at.elapsed(),
                                true,
                            );
                        }
                        let sync_timer = timing
                            .as_ref()
                            .map(|timing| timing.start(ObjectWriteStage::FinalizeSync));
                        sync_staged(file, release_len)?;
                        if let Some(timer) = sync_timer {
                            timer.complete();
                        }
                        if let Some(len) = release_len {
                            let advice_timer = timing
                                .as_ref()
                                .map(|timing| timing.start(ObjectWriteStage::FinalizeAdvice));
                            crate::raw_io::release_pages(file, len);
                            if let Some(timer) = advice_timer {
                                timer.complete();
                            }
                        }
                        let rename_timer = timing
                            .as_ref()
                            .map(|timing| timing.start(ObjectWriteStage::FinalizeRename));
                        let result = if replace {
                            staging.replace_to(&destination)
                        } else {
                            staging.rename_to(&destination)
                        };
                        if result.is_ok()
                            && let Some(timer) = rename_timer
                        {
                            timer.complete();
                        }
                        result
                    })
                    .await
                    .map_err(io_err)
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(writer) => writer.commit(destination.clone(), replace).await,
        }
    }

    pub(crate) async fn fsync_in_place(self) -> Result<(), BlobError> {
        match self {
            Self::Tokio {
                mut writer,
                release_len,
                ..
            } => {
                writer.flush().await.map_err(io_err)?;
                writer
                    .into_inner()
                    .into_owner()
                    .map_err(io_err)?
                    .run(move |file| sync_staged(file, release_len))
                    .await
                    .map_err(io_err)
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(writer) => writer.fsync_in_place().await,
        }
    }

    /// fsync the staged bytes without closing the handle, so a caller can run this concurrently
    /// with another file's commit and rename this one afterwards.
    pub(crate) async fn fsync_retained(mut self) -> Result<Self, BlobError> {
        match &mut self {
            Self::Tokio {
                writer,
                release_len,
                ..
            } => {
                writer.flush().await.map_err(io_err)?;
                let release_len = *release_len;
                writer
                    .get_ref()
                    .owner
                    .run(move |file| sync_staged(file, release_len))
                    .await
                    .map_err(io_err)?;
                Ok(self)
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(writer) => {
                writer.sync_retained().await?;
                Ok(self)
            }
        }
    }

    /// Rename a retained, already-fsynced staging file into its final destination.
    pub(crate) async fn rename_retained(self, destination: &AnchoredPath) -> Result<(), BlobError> {
        match self {
            Self::Tokio {
                writer, staging, ..
            } => {
                let owner = writer.into_inner().into_owner().map_err(io_err)?;
                let destination = destination.clone();
                owner
                    .run(move |_file| staging.rename_to(&destination))
                    .await
                    .map_err(io_err)
            }
            #[cfg(feature = "io-uring")]
            Self::Uring(writer) => writer.rename_retained(destination.clone()).await,
        }
    }

    /// Stop producing bytes. Abandoned blocking work still owns its lease, and all provisional
    /// names remain owned by the durable intent until the retained consumer proves quiescence.
    pub(crate) async fn abort(self) {
        #[cfg(feature = "io-uring")]
        if let Self::Uring(writer) = self {
            writer.abort().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::storage::{StorageToken, io::StorageIoWatch};
    use futures_util::FutureExt;
    use std::sync::Arc;

    #[tokio::test]
    async fn run_file_op_rejects_buffered_bytes_and_accepts_an_empty_sink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged");
        let mut staging = Staging::create(
            AnchoredPath::fixture(&path),
            false,
            None,
            crate::owned_file::test_lease(),
        )
        .await
        .unwrap();
        staging.run_file_op(|_| Ok(())).await.unwrap();
        staging.write_all(b"buffered").await.unwrap();
        assert!(
            staging.run_file_op(|_| Ok(())).await.is_err(),
            "a sink with buffered bytes must be refused rather than cloned over"
        );
    }

    #[tokio::test]
    async fn trim_failure_prevents_publication_and_in_place_success() {
        for rename in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("staged");
            let destination = dir.path().join("final");
            std::fs::write(&path, b"owned bytes").unwrap();
            // A read-only descriptor permits metadata/sync but rejects the required truncation.
            let staging = Staging::Tokio {
                writer: BufWriter::new(OwnedFile::new(FileOwner::new(
                    std::fs::File::open(&path).unwrap(),
                    crate::owned_file::test_lease(),
                ))),
                staging: AnchoredPath::fixture(&path),
                release_len: Some(8 * 1024 * 1024),
                prealloc_target: Some(8 * 1024 * 1024),
                prealloc_reserved: 0,
                written: 0,
            };
            let timing = Arc::new(ObjectWriteTimings::default());
            let result = if rename {
                staging
                    .commit_sampled(&AnchoredPath::fixture(&destination), Some(timing.clone()))
                    .await
            } else {
                staging.fsync_in_place().await
            };
            assert!(result.is_err(), "trim errors must not be ignored");
            if rename {
                let samples = timing.drain();
                assert!(samples.iter().any(|sample| {
                    sample.stage == ObjectWriteStage::FinalizeSync && !sample.completed
                }));
                assert!(
                    !samples
                        .iter()
                        .any(|sample| sample.stage == ObjectWriteStage::FinalizeRename)
                );
            }
            assert!(!destination.exists());
            assert_eq!(std::fs::read(path).unwrap(), b"owned bytes");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn finalization_releases_unused_preallocation_without_changing_bytes() {
        use std::os::unix::fs::MetadataExt;
        for rename in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("staged");
            let destination = dir.path().join("final");
            let mut staging = Staging::create(
                AnchoredPath::fixture(&path),
                false,
                Some(8 * 1024 * 1024),
                crate::owned_file::test_lease(),
            )
            .await
            .unwrap();
            let allocated = std::fs::metadata(&path).unwrap().blocks() * 512;
            let bytes = vec![37; 1024 * 1024 + 17];
            staging.write_all(&bytes).await.unwrap();
            let timing = Arc::new(ObjectWriteTimings::default());
            let output = if rename {
                staging
                    .commit_sampled(&AnchoredPath::fixture(&destination), Some(timing.clone()))
                    .await
                    .unwrap();
                destination
            } else {
                staging.fsync_in_place().await.unwrap();
                path
            };
            assert_eq!(std::fs::read(&output).unwrap(), bytes);
            if rename {
                let samples = timing.drain();
                for stage in [
                    ObjectWriteStage::FinalizeFlush,
                    ObjectWriteStage::FinalizeQueue,
                    ObjectWriteStage::FinalizeSync,
                    ObjectWriteStage::FinalizeAdvice,
                    ObjectWriteStage::FinalizeRename,
                ] {
                    assert!(
                        samples
                            .iter()
                            .any(|sample| { sample.stage == stage && sample.completed })
                    );
                }
            }
            let metadata = std::fs::metadata(&output).unwrap();
            assert_eq!(metadata.len(), bytes.len() as u64);
            if allocated >= 8 * 1024 * 1024 {
                assert!(
                    metadata.blocks() * 512 < 2 * 1024 * 1024,
                    "finalization must release unwritten preallocation past EOF"
                );
            }
        }
    }

    #[test]
    fn cancelled_finalization_keeps_queued_trim_and_rename_owned() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("staged");
            let destination = dir.path().join("final");
            let (mut watch, lease) = StorageIoWatch::new(
                StorageToken::generate(),
                StorageToken::generate(),
                Arc::new(()),
            );
            let mut staging = Staging::create(
                AnchoredPath::fixture(&path),
                false,
                Some(8 * 1024 * 1024),
                lease,
            )
            .await
            .unwrap();
            staging.write_all(b"complete staged bytes").await.unwrap();
            match &mut staging {
                Staging::Tokio { writer, .. } => writer.flush().await.unwrap(),
                #[cfg(feature = "io-uring")]
                Staging::Uring(_) => unreachable!(),
            }
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();
            assert!(
                staging
                    .commit(&AnchoredPath::fixture(&destination))
                    .now_or_never()
                    .is_none()
            );
            watch.cancel();
            assert!(watch.quiescent().now_or_never().is_none());
            assert!(path.exists());
            assert!(!destination.exists());
            release.send(()).unwrap();
            blocker.await.unwrap();
            watch.quiescent().await;
            assert!(!path.exists());
            assert_eq!(
                std::fs::read(destination).unwrap(),
                b"complete staged bytes"
            );
        });
    }

    #[tokio::test]
    async fn abort_retains_admitted_artifact_and_collision_preserves_existing_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("part");
        let (mut watch, lease) = StorageIoWatch::new(
            StorageToken::generate(),
            StorageToken::generate(),
            Arc::new(()),
        );
        let mut staging = Staging::create(AnchoredPath::fixture(&path), false, None, lease)
            .await
            .unwrap();
        staging.write_all(b"owned bytes").await.unwrap();
        staging.fsync_in_place().await.unwrap();
        watch.quiescent().await;
        let collision = Staging::create(
            AnchoredPath::fixture(&path),
            false,
            None,
            crate::owned_file::test_lease(),
        )
        .await;
        assert!(collision.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"owned bytes");

        let other = dir.path().join("aborted");
        let staging = Staging::create(
            AnchoredPath::fixture(&other),
            false,
            None,
            crate::owned_file::test_lease(),
        )
        .await
        .unwrap();
        staging.abort().await;
        assert!(
            other.exists(),
            "abort cannot discard the journal's physical ownership"
        );
    }

    #[test]
    fn cancelled_queued_create_cannot_report_quiescence_before_late_creation() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("queued");
            let anchored = AnchoredPath::fixture(&path);
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();
            let (mut watch, lease) = StorageIoWatch::new(
                StorageToken::generate(),
                StorageToken::generate(),
                Arc::new(()),
            );
            assert!(
                Staging::create(anchored, false, None, lease)
                    .now_or_never()
                    .is_none()
            );
            assert!(watch.quiescent().now_or_never().is_none());
            assert!(!path.exists());
            release.send(()).unwrap();
            blocker.await.unwrap();
            watch.quiescent().await;
            assert!(
                path.exists(),
                "late creation stays covered by the retained journal intent"
            );
        });
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn huge_declared_prealloc_hint_holds_no_blocks_before_bytes_and_writes_succeed() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged");
        let mut staging = Staging::create(
            AnchoredPath::fixture(&path),
            false,
            Some(5 * 1024 * 1024 * 1024 * 1024), // 5 TiB client-declared length
            crate::owned_file::test_lease(),
        )
        .await
        .unwrap();
        let before = std::fs::metadata(&path).unwrap();
        assert_eq!(before.len(), 0);
        assert_eq!(
            before.blocks(),
            0,
            "an untrusted header-only length must not reserve blocks before bytes arrive"
        );

        // A tiny legitimate body succeeds and leaves a tiny allocation, not a 5 TiB reservation.
        staging.write_all(b"small legitimate body").await.unwrap();
        staging.fsync_in_place().await.unwrap();
        let after = std::fs::metadata(&path).unwrap();
        assert_eq!(after.len(), b"small legitimate body".len() as u64);
        assert!(
            after.blocks() * 512 < 1024 * 1024,
            "finalized small staging file must not retain a huge preallocation"
        );

        // A genuine larger stream still receives incremental placement hints ahead of its bytes.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large");
        let mut staging = Staging::create(
            AnchoredPath::fixture(&path),
            false,
            Some(64 * 1024 * 1024),
            crate::owned_file::test_lease(),
        )
        .await
        .unwrap();
        let chunk = vec![7u8; 1024 * 1024];
        for _ in 0..2 {
            staging.write_all(&chunk).await.unwrap();
        }
        let progress = std::fs::metadata(&path).unwrap();
        assert!(
            progress.blocks() * 512 < 16 * 1024 * 1024,
            "incremental preallocation must stay bounded near written bytes"
        );
        staging.fsync_in_place().await.unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 2 * 1024 * 1024);
    }
}
