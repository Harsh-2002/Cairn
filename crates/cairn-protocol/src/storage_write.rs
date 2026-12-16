//! Runtime-neutral ownership of one admitted physical write (ARCH 8).

use cairn_types::blob::IndexSpoolState;
use cairn_types::error::Error;
use cairn_types::meta::{ActivityEntry, Mutation};
use cairn_types::storage::io::{StorageIoLease, StorageIoWatch};
use cairn_types::storage::{
    ObjectCreationPermit, PlannedStorageWrite, StorageAdmission, StorageCreationPermit,
    StorageToken, StorageWritePlan, StorageWriteTarget,
};
use cairn_types::traits::MetadataStore;
use cairn_types::{BlobStore, BucketName};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// One runtime-owned recovery slot. Clones retain the same admission until all associated
/// request, queue and actual backend operations have finished.
#[derive(Clone)]
pub struct StorageRecoveryPermit(Arc<dyn Send + Sync>);

impl StorageRecoveryPermit {
    pub fn new<T: Send + Sync + 'static>(lease: T) -> Self {
        Self(Arc::new(lease))
    }
}

impl std::fmt::Debug for StorageRecoveryPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StorageRecoveryPermit(<held>)")
    }
}

impl PartialEq for StorageRecoveryPermit {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for StorageRecoveryPermit {}

pub type StorageRecoveryAdmission = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Option<StorageRecoveryPermit>> + Send>> + Send + Sync,
>;

/// Exact recovery work, captured before admission can reach the Writer. The watch and lifetime
/// survive request cancellation, including an acknowledgement lost before any file was created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageWriteRecovery {
    pub plan: StorageWritePlan,
    pub io: StorageIoWatch,
    /// Includes both the bounded queue slot and the exclusive node-lock lifetime. Verification
    /// jobs must retain this same resource while probing possible outstanding kernel work.
    pub lifetime: StorageRecoveryPermit,
}

/// The serving process supplies its committed generation, exclusive node lifetime and existing
/// retained recovery queue. There is no implicit generation or unbounded fallback for writes.
#[derive(Clone)]
pub struct StorageWriteRuntime {
    generation: StorageToken,
    node_lifetime: Arc<dyn Send + Sync>,
    admission: StorageRecoveryAdmission,
    recover: Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>,
}

impl std::fmt::Debug for StorageWriteRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageWriteRuntime")
            .finish_non_exhaustive()
    }
}

impl StorageWriteRuntime {
    pub fn new(
        generation: StorageToken,
        node_lifetime: Arc<dyn Send + Sync>,
        admission: StorageRecoveryAdmission,
        recover: Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>,
    ) -> Self {
        Self {
            generation,
            node_lifetime,
            admission,
            recover,
        }
    }

    pub(crate) async fn prepare(
        &self,
        blob: &dyn BlobStore,
        bucket: BucketName,
        bucket_owner: cairn_types::id::UserId,
        bucket_created_at: cairn_types::Timestamp,
        target: StorageWriteTarget,
    ) -> Result<PreparedStorageWrite, Error> {
        let slot = (self.admission)().await.ok_or_else(|| {
            Error::Internal("storage recovery admission is unavailable".to_owned())
        })?;
        let planned = blob
            .plan_write(bucket, self.generation.clone(), target)?
            .with_bucket_snapshot(bucket_owner, bucket_created_at);
        let plan = planned.plan().clone();
        let lifetime = StorageRecoveryPermit::new((self.node_lifetime.clone(), slot));
        let (io, lease) = StorageIoWatch::new(
            plan.attempt.clone(),
            plan.generation.clone(),
            Arc::new(lifetime.clone()),
        );
        // Retain a child lease for the request lifetime so metadata finalization and abandonment
        // stay inside the same quiescence proof as the staging I/O.
        let retained = lease
            .try_child()
            .map_err(|error| Error::Internal(error.to_string()))?;
        Ok(PreparedStorageWrite {
            planned,
            lease,
            guard: StorageWriteGuard {
                recovery: Some(StorageWriteRecovery { plan, io, lifetime }),
                retained: Some(retained),
                recover: self.recover.clone(),
            },
        })
    }
}

pub(crate) struct PreparedStorageWrite {
    planned: PlannedStorageWrite,
    lease: StorageIoLease,
    guard: StorageWriteGuard,
}

impl PreparedStorageWrite {
    pub(crate) fn plan(&self) -> &StorageWritePlan {
        self.planned.plan()
    }

    pub(crate) fn admit(
        self,
        receipt: StorageAdmission,
    ) -> Result<(StorageCreationPermit, StorageWriteGuard), Error> {
        let permit = self.planned.admit(receipt, self.lease)?;
        Ok((permit, self.guard))
    }

    /// Consume an ordinary object plan without a Writer receipt. The guard stays armed until the
    /// publication savepoint, which is the only durable authority for this plan.
    pub(crate) fn into_object(self) -> Result<(ObjectCreationPermit, StorageWriteGuard), Error> {
        let permit = self.planned.into_object_permit(self.lease)?;
        Ok((permit, self.guard))
    }

    /// A typed admission miss owns no claim or files. An error or missing acknowledgement must
    /// instead leave the guard armed, because the Writer may already have committed admission.
    pub(crate) fn reject(mut self) {
        self.guard.disarm();
    }
}

pub(crate) struct StorageWriteGuard {
    recovery: Option<StorageWriteRecovery>,
    /// Keeps the request's I/O watch non-quiescent while publication/finalization is active. A
    /// cancellation or recovery waits for this lease (and any children) to drop.
    retained: Option<StorageIoLease>,
    recover: Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>,
}

impl StorageWriteGuard {
    pub(crate) fn publication(
        &self,
        operation: Mutation,
        index_spool: IndexSpoolState,
        activity: Option<Box<ActivityEntry>>,
        webhooks: Vec<cairn_types::meta::WebhookEntry>,
    ) -> Mutation {
        Mutation::PublishStorageWrite {
            plan: Box::new(
                self.recovery
                    .as_ref()
                    .expect("armed storage publication")
                    .plan
                    .clone(),
            ),
            operation: Box::new(operation),
            index_spool,
            activity,
            webhooks,
        }
    }

    /// Publication of a plan that was never journaled. The Writer re-establishes generation,
    /// bucket incarnation and exact path availability inside the same savepoint.
    pub(crate) fn planned_publication(
        &self,
        operation: Mutation,
        index_spool: IndexSpoolState,
        activity: Option<Box<ActivityEntry>>,
        webhooks: Vec<cairn_types::meta::WebhookEntry>,
        relaxed: bool,
    ) -> Mutation {
        Mutation::PublishObjectWrite {
            plan: Box::new(
                self.recovery
                    .as_ref()
                    .expect("armed object publication")
                    .plan
                    .clone(),
            ),
            operation: Box::new(operation),
            index_spool,
            activity,
            webhooks,
            relaxed,
        }
    }

    pub(crate) fn enqueue_recovery(&mut self) -> bool {
        let Some(recovery) = &self.recovery else {
            return true;
        };
        recovery.io.cancel();
        if (self.recover)(recovery.clone()) {
            self.recovery = None;
            self.retained = None;
            true
        } else {
            false
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.recovery = None;
    }

    /// The plan this guard will publish or abandon.
    pub(crate) fn object_plan(&self) -> Option<&StorageWritePlan> {
        self.recovery.as_ref().map(|recovery| &recovery.plan)
    }

    /// Bind the final durable row identity before metadata finalization and publication.
    pub(crate) fn set_object_row_id(&mut self, row_id: &str) -> Result<(), Error> {
        let plan = &mut self
            .recovery
            .as_mut()
            .ok_or_else(|| Error::Internal("storage write guard is disarmed".into()))?
            .plan;
        match &mut plan.target {
            StorageWriteTarget::Object { row_id: target, .. }
            | StorageWriteTarget::Completion { row_id: target, .. } => {
                *target = row_id.to_owned();
                Ok(())
            }
            StorageWriteTarget::Part { .. } => Err(Error::Internal(
                "row identity is only valid for object storage targets".into(),
            )),
        }
    }

    /// A child lease for durable metadata finalization under this request's quiescence proof.
    pub(crate) fn finalize_lease(&self) -> Result<StorageIoLease, Error> {
        self.retained
            .as_ref()
            .ok_or_else(|| Error::Internal("storage write guard has no retained I/O lease".into()))?
            .try_child()
            .map_err(|error| Error::Internal(error.to_string()))
    }

    /// Disarm cleanup and return the publication plan with its own finalization lease after the
    /// Writer has durably published the row. From this point a cancellation or finalization error
    /// must leave the live row and its durable files untouched (STO-03); only a pre-publication
    /// rejection may abandon the plan.
    pub(crate) fn take_finalization(
        &mut self,
    ) -> Result<(StorageWritePlan, StorageIoLease), Error> {
        let recovery = self
            .recovery
            .take()
            .ok_or_else(|| Error::Internal("storage write guard has no publication plan".into()))?;
        let retained = self.retained.as_ref().ok_or_else(|| {
            Error::Internal("storage write guard has no retained I/O lease".into())
        })?;
        let lease = retained
            .try_child()
            .map_err(|error| Error::Internal(error.to_string()))?;
        Ok((recovery.plan, lease))
    }

    /// Synchronously make abandonment durable at an error boundary: prove backend quiescence,
    /// submit `AbandonObjectWrite` (which records exact cleanup debt and blocks later startup
    /// rebuild publication), then hand the same record to the recovery consumer for physical
    /// cleanup. On failure the guard stays armed so its Drop still queues recovery.
    pub(crate) async fn abandon_object_durable(
        &mut self,
        meta: &dyn MetadataStore,
        blob: &dyn BlobStore,
    ) -> Result<(), Error> {
        let Some(recovery) = self.recovery.clone() else {
            return Ok(());
        };
        if !matches!(recovery.plan.target, StorageWriteTarget::Object { .. }) {
            let _ = self.enqueue_recovery();
            return Ok(());
        }
        // Our own retained lease must drop before quiescence can complete.
        self.retained = None;
        let mut io = recovery.io.clone();
        let proof = io.quiescent().await;
        let (_, lease) = StorageIoWatch::new(
            recovery.plan.attempt.clone(),
            recovery.plan.generation.clone(),
            Arc::new(recovery.lifetime.clone()),
        );
        blob.confirm_storage_quiescence(&recovery.plan, lease)
            .await
            .map_err(|error| Error::Internal(error.to_string()))?;
        meta.submit(Mutation::AbandonObjectWrite {
            plan: Box::new(recovery.plan.clone()),
            quiescence: proof,
        })
        .await?;
        self.recovery = None;
        // The durable cleanup debt is already committed; the recovery consumer performs the
        // physical reclamation (and its retry/claim bookkeeping) as usual.
        if !(self.recover)(recovery) {
            tracing::error!(
                "storage recovery queue is unavailable after durable object abandonment; \
                 cleanup debt remains for the background/startup reclaimer"
            );
        }
        Ok(())
    }
}

impl Drop for StorageWriteGuard {
    fn drop(&mut self) {
        if let Some(recovery) = self.recovery.take() {
            self.retained = None;
            recovery.io.cancel();
            let _ = (self.recover)(recovery);
        }
    }
}
