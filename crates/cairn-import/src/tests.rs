//! Engine orchestration tests against in-memory doubles: copy-all, pagination, transient-retry,
//! resume-from-cursor, and cooperative cancellation. No network.

use super::*;
use bytes::Bytes;
use cairn_types::error::BlobError;
use futures_util::StreamExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::sync::Notify;

fn body_of(data: Vec<u8>) -> cairn_types::BlobStream {
    Box::pin(futures_util::stream::once(async move {
        Ok::<Bytes, BlobError>(Bytes::from(data))
    }))
}

/// A fake source with a fixed object set per bucket, cursor = a stringified offset. It can be told
/// to fail `get_object` for a key a number of times (transiently) before succeeding.
#[derive(Clone, Copy)]
enum FakeFailure {
    Retryable,
    Unavailable,
    Terminal,
}

struct FakeSource {
    data: BTreeMap<String, Vec<(String, Vec<u8>)>>,
    metadata: BTreeMap<String, Vec<(String, String)>>,
    page_size: usize,
    fail_get: StdMutex<BTreeMap<String, (FakeFailure, u32)>>,
    fail_list: StdMutex<u32>,
}

impl FakeSource {
    fn new(page_size: usize) -> Self {
        Self {
            data: BTreeMap::new(),
            metadata: BTreeMap::new(),
            page_size,
            fail_get: StdMutex::new(BTreeMap::new()),
            fail_list: StdMutex::new(0),
        }
    }
    fn with_bucket(mut self, name: &str, objects: &[(&str, &[u8])]) -> Self {
        self.data.insert(
            name.to_owned(),
            objects
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.to_vec()))
                .collect(),
        );
        self
    }
    fn with_metadata(mut self, key: &str, metadata: &[(&str, &str)]) -> Self {
        self.metadata.insert(
            key.to_owned(),
            metadata
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        );
        self
    }
}

#[async_trait]
impl SourceReader for FakeSource {
    async fn list_buckets(&self) -> Result<Vec<String>, ImportError> {
        Ok(self.data.keys().cloned().collect())
    }
    async fn list_objects(
        &self,
        bucket: &str,
        cursor: Option<&str>,
        _max_keys: u32,
    ) -> Result<ObjectPage, ImportError> {
        {
            let mut fails = self.fail_list.lock().unwrap();
            if *fails > 0 {
                *fails -= 1;
                return Err(ImportError::Unavailable(
                    "scripted source outage while listing".to_owned(),
                ));
            }
        }
        let objs = self
            .data
            .get(bucket)
            .ok_or_else(|| ImportError::Terminal(format!("no such source bucket {bucket}")))?;
        let offset: usize = cursor.and_then(|c| c.parse().ok()).unwrap_or(0);
        let end = (offset + self.page_size).min(objs.len());
        let page: Vec<RemoteObject> = objs[offset..end]
            .iter()
            .map(|(k, v)| RemoteObject {
                key: k.clone(),
                size: v.len() as u64,
                etag: None,
            })
            .collect();
        let is_truncated = end < objs.len();
        Ok(ObjectPage {
            objects: page,
            next_cursor: is_truncated.then(|| end.to_string()),
            is_truncated,
        })
    }
    async fn get_object(&self, bucket: &str, key: &str) -> Result<SourceObject, ImportError> {
        {
            let mut fails = self.fail_get.lock().unwrap();
            if let Some((kind, n)) = fails.get_mut(key)
                && *n > 0
            {
                *n -= 1;
                return Err(match kind {
                    FakeFailure::Retryable => {
                        ImportError::Retryable("scripted transient failure".to_owned())
                    }
                    FakeFailure::Unavailable => {
                        ImportError::Unavailable("scripted source outage".to_owned())
                    }
                    FakeFailure::Terminal => {
                        ImportError::Terminal("scripted permanent failure".to_owned())
                    }
                });
            }
        }
        let objs = self.data.get(bucket).unwrap();
        let (_, bytes) = objs.iter().find(|(k, _)| k == key).unwrap();
        Ok(SourceObject {
            key: key.to_owned(),
            size: bytes.len() as u64,
            etag: None,
            content_type: Some("application/octet-stream".to_owned()),
            user_metadata: self.metadata.get(key).cloned().unwrap_or_default(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            tags: vec![],
            body: body_of(bytes.clone()),
        })
    }
}

type DestKey = (String, String);
type MetadataMap = BTreeMap<DestKey, Vec<(String, String)>>;

/// Records every written object (bucket, key, bytes) after draining its stream.
#[derive(Default)]
struct RecordingDest {
    buckets: StdMutex<Vec<String>>,
    objects: StdMutex<BTreeMap<DestKey, Vec<u8>>>,
    metadata: StdMutex<MetadataMap>,
}

#[async_trait]
impl DestWriter for RecordingDest {
    async fn ensure_bucket(&self, bucket: &str) -> Result<(), ImportError> {
        self.buckets.lock().unwrap().push(bucket.to_owned());
        Ok(())
    }
    async fn put_object(&self, bucket: &str, obj: SourceObject) -> Result<(), ImportError> {
        let mut body = obj.body;
        let mut buf = Vec::new();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|e| ImportError::Retryable(e.to_string()))?;
            buf.extend_from_slice(&chunk);
        }
        self.objects
            .lock()
            .unwrap()
            .insert((bucket.to_owned(), obj.key.clone()), buf);
        self.metadata
            .lock()
            .unwrap()
            .insert((bucket.to_owned(), obj.key), obj.user_metadata);
        Ok(())
    }
}

/// Destination double that enters a PUT and then never makes progress. The engine's whole-object
/// deadline must cancel it and release the shared global permit.
struct StalledDest {
    entered: Arc<Notify>,
}

#[async_trait]
impl DestWriter for StalledDest {
    async fn ensure_bucket(&self, _bucket: &str) -> Result<(), ImportError> {
        Ok(())
    }

    async fn put_object(&self, _bucket: &str, _obj: SourceObject) -> Result<(), ImportError> {
        self.entered.notify_one();
        std::future::pending::<Result<(), ImportError>>().await
    }
}

/// Collects progress snapshots; can request cancellation after `cancel_after` reports.
struct CollectProgress {
    snapshots: StdMutex<Vec<Vec<ImportBucketProgress>>>,
    cancel_after: Option<usize>,
}

impl CollectProgress {
    fn new() -> Self {
        Self {
            snapshots: StdMutex::new(Vec::new()),
            cancel_after: None,
        }
    }
    fn cancelling_after(n: usize) -> Self {
        Self {
            snapshots: StdMutex::new(Vec::new()),
            cancel_after: Some(n),
        }
    }
}

#[async_trait]
impl ProgressSink for CollectProgress {
    async fn report(&self, buckets: &[ImportBucketProgress]) -> bool {
        let mut snaps = self.snapshots.lock().unwrap();
        snaps.push(buckets.to_vec());
        match self.cancel_after {
            Some(n) => snaps.len() < n,
            None => true,
        }
    }
}

fn plan(src: &str, dst: &str) -> BucketPlan {
    BucketPlan {
        source_bucket: src.to_owned(),
        dest_bucket: dst.to_owned(),
        cursor: None,
        objects_done: 0,
        objects_failed: 0,
        bytes_done: 0,
    }
}

fn engine() -> ImportEngine {
    ImportEngine::new(ImportOpts {
        base_backoff_secs: 0,
        max_backoff_secs: 0,
        ..ImportOpts::default()
    })
}

#[tokio::test]
async fn copies_all_objects_across_pages() {
    let source = FakeSource::new(2).with_bucket(
        "src",
        &[
            ("a.txt", b"aaa"),
            ("b.txt", b"bbbb"),
            ("c.txt", b"cc"),
            ("d.txt", b"d"),
            ("e.txt", b"eeeee"),
        ],
    );
    let dest = RecordingDest::default();
    let progress = CollectProgress::new();
    let report = engine()
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;

    assert_eq!(report.objects_copied, 5);
    assert_eq!(report.bytes_copied, 3 + 4 + 2 + 1 + 5);
    assert!(!report.cancelled);
    let objs = dest.objects.lock().unwrap();
    assert_eq!(objs.len(), 5);
    assert_eq!(objs[&("dst".to_owned(), "a.txt".to_owned())], b"aaa");
    assert_eq!(objs[&("dst".to_owned(), "e.txt".to_owned())], b"eeeee");
    // The destination bucket was ensured.
    assert_eq!(&*dest.buckets.lock().unwrap(), &["dst".to_owned()]);
    // The final snapshot marks the bucket completed.
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Completed);
    assert_eq!(last[0].objects_done, 5);
}

#[tokio::test]
async fn retries_transient_get_failures() {
    let source = FakeSource::new(10).with_bucket("src", &[("flaky.txt", b"payload")]);
    // Fail the first two GETs, then succeed.
    source
        .fail_get
        .lock()
        .unwrap()
        .insert("flaky.txt".to_owned(), (FakeFailure::Retryable, 2));
    let dest = RecordingDest::default();
    let report = engine()
        .run(
            &source,
            &dest,
            &[plan("src", "dst")],
            &CollectProgress::new(),
        )
        .await;
    assert_eq!(report.objects_copied, 1);
    assert_eq!(report.objects_failed, 0);
    assert_eq!(
        dest.objects.lock().unwrap()[&("dst".to_owned(), "flaky.txt".to_owned())],
        b"payload"
    );
}

#[tokio::test]
async fn gives_up_after_attempt_budget_but_job_continues() {
    let source = FakeSource::new(10).with_bucket("src", &[("bad.txt", b"x"), ("good.txt", b"yy")]);
    // bad.txt fails more times than the (small) attempt budget; good.txt still lands.
    source
        .fail_get
        .lock()
        .unwrap()
        .insert("bad.txt".to_owned(), (FakeFailure::Retryable, 99));
    let dest = RecordingDest::default();
    let eng = ImportEngine::new(ImportOpts {
        max_attempts: 3,
        base_backoff_secs: 0,
        max_backoff_secs: 0,
        ..ImportOpts::default()
    });
    let progress = CollectProgress::new();
    let report = eng
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;
    assert_eq!(report.objects_copied, 1); // good.txt
    let objs = dest.objects.lock().unwrap();
    assert!(objs.contains_key(&("dst".to_owned(), "good.txt".to_owned())));
    assert!(!objs.contains_key(&("dst".to_owned(), "bad.txt".to_owned())));
    // A Retryable failure past the budget fails the bucket (and stops advancing its cursor) so
    // the job cannot report success while the object is absent; the good object still landed.
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Failed);
    assert_eq!(last[0].objects_failed, 1);
    assert_eq!(report.objects_failed, 1);
    assert_eq!(last[0].cursor, None, "failed page must remain resumable");
    assert!(last[0].last_error.is_some());
}

#[tokio::test]
async fn unavailable_outage_longer_than_budget_auto_resumes_without_skipping() {
    let source = FakeSource::new(10).with_bucket("src", &[("flaky.txt", b"payload")]);
    *source.fail_list.lock().unwrap() = 4;
    source
        .fail_get
        .lock()
        .unwrap()
        .insert("flaky.txt".to_owned(), (FakeFailure::Unavailable, 5));
    let dest = RecordingDest::default();
    let eng = ImportEngine::new(ImportOpts {
        max_attempts: 1,
        base_backoff_secs: 0,
        max_backoff_secs: 0,
        ..ImportOpts::default()
    });
    let progress = CollectProgress::new();
    let report = eng
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;
    assert_eq!(report.objects_copied, 1);
    assert_eq!(report.objects_failed, 0);
    assert_eq!(
        dest.objects.lock().unwrap()[&("dst".to_owned(), "flaky.txt".to_owned())],
        b"payload"
    );
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Completed);
}

#[tokio::test]
async fn resume_after_retryable_exhaustion_recovers_the_failed_page() {
    let source = FakeSource::new(10).with_bucket("src", &[("bad.txt", b"x"), ("good.txt", b"yy")]);
    // Exactly one failure: with max_attempts=1 the first run exhausts the budget for bad.txt;
    // the explicit resume replays the same cursor and copies it plus the idempotent good object.
    source
        .fail_get
        .lock()
        .unwrap()
        .insert("bad.txt".to_owned(), (FakeFailure::Retryable, 1));
    let dest = RecordingDest::default();
    let eng = ImportEngine::new(ImportOpts {
        max_attempts: 1,
        base_backoff_secs: 0,
        max_backoff_secs: 0,
        ..ImportOpts::default()
    });
    let progress = CollectProgress::new();
    let first = eng
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;
    assert_eq!(first.objects_failed, 1);
    let snapshot = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(snapshot[0].state, ImportState::Failed);
    assert_eq!(snapshot[0].cursor, None);
    assert!(
        !dest
            .objects
            .lock()
            .unwrap()
            .contains_key(&("dst".to_owned(), "bad.txt".to_owned()))
    );

    let resumed = BucketPlan {
        source_bucket: "src".to_owned(),
        dest_bucket: "dst".to_owned(),
        cursor: snapshot[0].cursor.clone(),
        objects_done: snapshot[0].objects_done,
        objects_failed: snapshot[0].objects_failed,
        bytes_done: snapshot[0].bytes_done,
    };
    let second = eng.run(&source, &dest, &[resumed], &progress).await;
    // Failures are cumulative like objects_copied; no new failure was recorded on the resume.
    assert_eq!(second.objects_failed, 1);
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Completed);
    let objs = dest.objects.lock().unwrap();
    assert_eq!(objs[&("dst".to_owned(), "bad.txt".to_owned())], b"x");
    assert_eq!(objs[&("dst".to_owned(), "good.txt".to_owned())], b"yy");
}

#[tokio::test]
async fn terminal_failure_is_recorded_and_skipped_without_blocking_cursor() {
    let source = FakeSource::new(10).with_bucket("src", &[("gone.txt", b"x"), ("ok.txt", b"y")]);
    source
        .fail_get
        .lock()
        .unwrap()
        .insert("gone.txt".to_owned(), (FakeFailure::Terminal, 1));
    let dest = RecordingDest::default();
    let progress = CollectProgress::new();
    let report = engine()
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;
    assert_eq!(report.objects_copied, 1);
    assert_eq!(report.objects_failed, 1);
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Completed);
    assert_eq!(last[0].objects_failed, 1);
    assert!(last[0].last_error.is_some());
    assert!(
        dest.objects
            .lock()
            .unwrap()
            .contains_key(&("dst".to_owned(), "ok.txt".to_owned()))
    );
}

#[tokio::test]
async fn resumes_from_cursor() {
    let source = FakeSource::new(2)
        .with_bucket("src", &[("a", b"1"), ("b", b"2"), ("c", b"3"), ("d", b"4")]);
    let dest = RecordingDest::default();
    // Start at offset "2" (skip a,b) with 2 already done from a prior run.
    let mut p = plan("src", "dst");
    p.cursor = Some("2".to_owned());
    p.objects_done = 2;
    p.bytes_done = 2;
    let report = engine()
        .run(&source, &dest, &[p], &CollectProgress::new())
        .await;
    // Only c and d copied this run, but cumulative progress reflects the prior two.
    let objs = dest.objects.lock().unwrap();
    assert_eq!(objs.len(), 2);
    assert!(objs.contains_key(&("dst".to_owned(), "c".to_owned())));
    assert!(objs.contains_key(&("dst".to_owned(), "d".to_owned())));
    assert!(!objs.contains_key(&("dst".to_owned(), "a".to_owned())));
    assert_eq!(report.objects_copied, 4); // 2 prior + 2 this run
}

#[tokio::test]
async fn cancellation_stops_cleanly() {
    // 3 pages of 1 object; cancel after the first report.
    let source = FakeSource::new(1).with_bucket("src", &[("a", b"1"), ("b", b"2"), ("c", b"3")]);
    let dest = RecordingDest::default();
    let progress = CollectProgress::cancelling_after(1);
    let report = engine()
        .run(&source, &dest, &[plan("src", "dst")], &progress)
        .await;
    assert!(report.cancelled);
    // Fewer than all three objects were copied, and the bucket is marked cancelled.
    assert!(dest.objects.lock().unwrap().len() < 3);
    let last = progress.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0].state, ImportState::Cancelled);
}

/// CAIRN-AUD-019 regression: two independently scheduled jobs share one global permit. A timed-out
/// first job must drop that permit before retry/backoff so the later job completes, and the budget
/// returns to its full count after both futures finish.
#[tokio::test]
async fn timed_out_job_releases_shared_permit_for_later_job() {
    let global = Arc::new(Semaphore::new(1));
    let entered = Arc::new(Notify::new());
    let stalled_source = Arc::new(FakeSource::new(1).with_bucket("slow", &[("stalled", b"x")]));
    let stalled_dest = Arc::new(StalledDest {
        entered: entered.clone(),
    });
    let stalled_progress = Arc::new(CollectProgress::new());
    let opts = ImportOpts {
        object_workers: 1,
        global_max_inflight: 1,
        max_attempts: 1,
        base_backoff_secs: 0,
        max_backoff_secs: 0,
        whole_object_timeout: Duration::from_millis(100),
        ..ImportOpts::default()
    };
    let stalled_engine = ImportEngine::new(opts.clone()).with_global_semaphore(global.clone());
    let first = tokio::spawn(async move {
        stalled_engine
            .run(
                stalled_source.as_ref(),
                stalled_dest.as_ref(),
                &[plan("slow", "slow-dest")],
                stalled_progress.as_ref(),
            )
            .await
    });

    entered.notified().await;
    assert_eq!(global.available_permits(), 0, "stalled job holds permit");

    let fast_source = FakeSource::new(1).with_bucket("fast", &[("ready", b"ok")]);
    let fast_dest = RecordingDest::default();
    let fast_engine = ImportEngine::new(opts).with_global_semaphore(global.clone());
    let fast_report = tokio::time::timeout(
        Duration::from_secs(2),
        fast_engine.run(
            &fast_source,
            &fast_dest,
            &[plan("fast", "fast-dest")],
            &CollectProgress::new(),
        ),
    )
    .await
    .expect("later job must progress after the first deadline");

    let _ = first.await.expect("stalled job task joins");
    assert_eq!(fast_report.objects_copied, 1);
    assert_eq!(
        fast_dest.objects.lock().unwrap()[&("fast-dest".to_owned(), "ready".to_owned())],
        b"ok"
    );
    assert_eq!(
        global.available_permits(),
        1,
        "all timeout/copy paths release the shared permit"
    );
}

#[tokio::test]
async fn import_strips_reserved_replica_control_metadata_case_insensitively() {
    let source = FakeSource::new(4)
        .with_bucket("src", &[("forged", b"payload")])
        .with_metadata(
            "forged",
            &[
                ("normal", "kept"),
                ("cairn-replica", "true"),
                ("CAIRN-REPLICA-acl", "forged-acl"),
                ("cairn-replica-version-id", "attacker-version"),
            ],
        );
    let dest = RecordingDest::default();
    let report = engine()
        .run(
            &source,
            &dest,
            &[plan("src", "dst")],
            &CollectProgress::new(),
        )
        .await;
    assert_eq!(report.objects_copied, 1);
    let metadata = dest.metadata.lock().unwrap();
    let copied = &metadata[&("dst".to_owned(), "forged".to_owned())];
    assert_eq!(copied, &vec![("normal".to_owned(), "kept".to_owned())]);
}

/// A source listing that never returns must still yield promptly when the operator cancels: the
/// engine races the listing future against a live cancellation poll instead of awaiting it forever.
struct HangingListSource;

#[async_trait]
impl SourceReader for HangingListSource {
    async fn list_buckets(&self) -> Result<Vec<String>, ImportError> {
        Ok(vec!["src".to_owned()])
    }
    async fn list_objects(
        &self,
        _bucket: &str,
        _cursor: Option<&str>,
        _max_keys: u32,
    ) -> Result<ObjectPage, ImportError> {
        std::future::pending().await
    }
    async fn get_object(&self, _bucket: &str, _key: &str) -> Result<SourceObject, ImportError> {
        unreachable!("no objects should be fetched")
    }
}

struct CancellingProgress;

#[async_trait]
impl ProgressSink for CancellingProgress {
    async fn report(&self, _buckets: &[ImportBucketProgress]) -> bool {
        true
    }
    async fn cancellation_requested(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn cancellation_abandons_a_hanging_listing_promptly() {
    let dest = RecordingDest::default();
    let report = tokio::time::timeout(
        Duration::from_secs(2),
        engine().run(
            &HangingListSource,
            &dest,
            &[plan("src", "dst")],
            &CancellingProgress,
        ),
    )
    .await
    .expect("cancellation select must not wait for the hung listing");
    assert!(report.cancelled);
    assert_eq!(report.objects_copied, 0);
    assert!(dest.objects.lock().unwrap().is_empty());
}
