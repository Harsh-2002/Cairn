//! Exact admitted names, anchored to directory descriptors. No operation follows a path component
//! selected by a key, and no asynchronous namespace operation can outlive its storage lease.

use crate::io_err;
use crate::timing::{ObjectWriteStage, ObjectWriteTimings};
use cairn_types::storage::{
    ObjectCreationPermit, StorageCreationPermit, StoragePathRole, StorageWritePlan,
    io::StorageIoLease,
};
use cairn_types::{BlobError, StoragePath};
use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, mkdirat, open, unlinkat};
use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Open below an already trusted directory without crossing even a same-device bind mount.
/// Device/inode comparisons alone cannot establish this boundary. Unsupported kernels or
/// platforms fail closed rather than quietly reverting to a weaker path walk.
pub(crate) fn open_beneath(
    parent: &File,
    name: impl rustix::path::Arg,
    flags: OFlags,
    mode: Mode,
) -> std::io::Result<File> {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::ResolveFlags;
        rustix::fs::openat2(
            parent,
            name,
            flags,
            mode,
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
        )
        .map(File::from)
        .map_err(|error| match error {
            rustix::io::Errno::NOSYS | rustix::io::Errno::INVAL => std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "storage requires openat2 with no-mount and no-symlink resolution support",
            ),
            error => error.into(),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (parent, name, flags, mode);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "storage mount-safe directory resolution is unavailable on this platform",
        ))
    }
}

/// Initialize only the configured root and its known staging children. The caller retains
/// exclusive maintenance ownership through this synchronous operation. The configured root
/// may itself be a mount; none of its descendants may cross another mount or follow a symlink.
pub(crate) fn initialize(root: &Path) -> std::io::Result<()> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory: File = match open(root, flags, Mode::empty()) {
        Ok(file) => file.into(),
        Err(rustix::io::Errno::NOENT) => {
            let name = root
                .file_name()
                .ok_or_else(|| std::io::Error::other("missing storage root name"))?;
            let parent = root
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let parent: File = open(parent, flags, Mode::empty())?.into();
            match mkdirat(&parent, name, Mode::from_bits_truncate(0o700)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
            let directory: File = rustix::fs::openat(&parent, name, flags, Mode::empty())?.into();
            parent.sync_all()?;
            directory
        }
        Err(error) => return Err(error.into()),
    };
    let staging = ensure_directory(&directory, ".staging", None)?;
    ensure_directory(&staging, "multipart", None)?;
    Ok(())
}

fn ensure_directory(
    parent: &File,
    name: &str,
    timing: Option<&ObjectWriteTimings>,
) -> std::io::Result<File> {
    let directory = open_directory(parent, name, true)?;
    // EXIST can race a creator whose parent barrier has not completed yet.
    let timer = timing.map(|timing| timing.start(ObjectWriteStage::NamespaceParentSync));
    parent.sync_all()?;
    if let Some(timer) = timer {
        timer.complete();
    }
    Ok(directory)
}

/// Parents whose new child entry must be durable before any dependent file is created.
///
/// Sibling directories share one parent barrier: an ordinary PUT prepares `.staging` and its
/// bucket directory under the same data root, so one fsync of that root persists both entries.
/// Barriers are deduplicated by device and inode and still complete inside the same
/// non-cancellable preparation job, before [`AnchoredPath`] can create a file.
#[derive(Default)]
struct ParentBarriers {
    order: Vec<(u64, u64)>,
    parents: HashMap<(u64, u64), Arc<File>>,
}

impl ParentBarriers {
    fn record(&mut self, parent: &Arc<File>) -> std::io::Result<()> {
        let stat = fstat(&**parent)?;
        let key = (stat.st_dev, stat.st_ino);
        if let std::collections::hash_map::Entry::Vacant(entry) = self.parents.entry(key) {
            entry.insert(parent.clone());
            self.order.push(key);
        }
        Ok(())
    }

    fn sync(&self, timing: Option<&ObjectWriteTimings>) -> std::io::Result<()> {
        for key in &self.order {
            let parent = &self.parents[key];
            let timer = timing.map(|timing| timing.start(ObjectWriteStage::NamespaceParentSync));
            parent.sync_all()?;
            if let Some(timer) = timer {
                timer.complete();
            }
        }
        Ok(())
    }
}

fn prepare_directory(
    parent: &Arc<File>,
    name: &str,
    barriers: &mut ParentBarriers,
) -> std::io::Result<File> {
    let directory = open_directory(parent, name, true)?;
    barriers.record(parent)?;
    Ok(directory)
}

/// Keep the shared lock on this open description, so cloned anchored paths and queued jobs
/// exclude empty-directory pruning until their final File reference is released.
fn open_directory(parent: &File, name: &str, create: bool) -> std::io::Result<File> {
    loop {
        if create {
            match mkdirat(parent, name, Mode::from_bits_truncate(0o700)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let directory = match open_beneath(
            parent,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(directory) => directory,
            Err(error) if create && error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if let Some(directory) = lock_linked_directory(parent, name, directory)? {
            return Ok(directory);
        }
        // A pruner may have won between open and flock, including while flock waited. Reopen
        // the linked name; an already-unlinked descriptor must never become a creation target.
    }
}

fn lock_linked_directory(
    parent: &File,
    name: &str,
    directory: File,
) -> std::io::Result<Option<File>> {
    rustix::fs::flock(&directory, rustix::fs::FlockOperation::LockShared)?;
    let expected = fstat(&directory)?;
    let named = match rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(named) => named,
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if expected.st_nlink == 0 || named.st_dev != expected.st_dev || named.st_ino != expected.st_ino
    {
        return Ok(None);
    }
    if expected.st_dev != fstat(parent)?.st_dev
        || FileType::from_raw_mode(named.st_mode) != FileType::Directory
    {
        return Err(std::io::Error::other("unsupported storage directory"));
    }
    Ok(Some(directory))
}

#[derive(Clone, Debug)]
pub(crate) struct AnchoredPath {
    pub(crate) parent: Arc<File>,
    name: String,
}

impl AnchoredPath {
    /// One sibling name in the same already-open directory.
    pub(crate) fn sibling(&self, name: impl Into<String>) -> Self {
        Self {
            parent: self.parent.clone(),
            name: name.into(),
        }
    }

    /// Must run inside a leased blocking operation. EXCL preserves unexpected existing artifacts.
    pub(crate) fn create_new(&self) -> std::io::Result<File> {
        let file = open_beneath(
            &self.parent,
            self.name.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_bits_truncate(0o600),
        )?;
        // io_uring references retain this open file description through kernel completion, even
        // after process death. Exact cleanup must acquire the same inode's lock before unlink.
        crate::try_lock_exclusive(&file)?;
        Ok(file)
    }

    pub(crate) fn open_regular(&self) -> std::io::Result<File> {
        let file = open_beneath(
            &self.parent,
            self.name.as_str(),
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let stat = fstat(&file)?;
        if stat.st_nlink != 1 || FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(std::io::Error::other("unsupported storage file"));
        }
        Ok(file)
    }

    pub(crate) fn rename_to(&self, destination: &Self) -> std::io::Result<()> {
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        {
            rustix::fs::renameat_with(
                &*self.parent,
                self.name.as_str(),
                &*destination.parent,
                destination.name.as_str(),
                rustix::fs::RenameFlags::NOREPLACE,
            )?;
            Ok(())
        }
        #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
        {
            let _ = destination;
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "exclusive storage rename unavailable",
            ))
        }
    }

    /// Atomically replace an existing destination.
    ///
    /// Reserved for durable metadata finalization/maintenance and archive exchanges. An
    /// exchange must hold and revalidate the old and new inode locks before replacement.
    /// New object publication keeps the [`Self::rename_to`] no-replace guarantee.
    pub(crate) fn replace_to(&self, destination: &Self) -> std::io::Result<()> {
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        {
            rustix::fs::renameat_with(
                &*self.parent,
                self.name.as_str(),
                &*destination.parent,
                destination.name.as_str(),
                rustix::fs::RenameFlags::empty(),
            )?;
            Ok(())
        }
        #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
        {
            let _ = destination;
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "atomic storage replacement unavailable",
            ))
        }
    }

    /// Immediate scratch unlink is allowed only for the descriptor just created by this attempt.
    /// Its journal alias still needs a namespace barrier before cleanup debt can be retired.
    pub(crate) fn unlink_created(&self, file: &File) -> std::io::Result<()> {
        self.unlink_link(file)
    }

    fn unlink_link(&self, file: &File) -> std::io::Result<()> {
        self.require_link(file)?;
        unlinkat(&*self.parent, self.name.as_str(), AtFlags::empty())?;
        Ok(())
    }

    /// Check that the held, exclusively locked inode still owns this exact name.
    pub(crate) fn require_link(&self, file: &File) -> std::io::Result<()> {
        let expected = fstat(file)?;
        let actual =
            rustix::fs::statat(&*self.parent, self.name.as_str(), AtFlags::SYMLINK_NOFOLLOW)?;
        if expected.st_dev != actual.st_dev
            || expected.st_ino != actual.st_ino
            || actual.st_nlink != 1
            || FileType::from_raw_mode(actual.st_mode) != FileType::RegularFile
        {
            return Err(std::io::Error::other("storage file identity changed"));
        }
        Ok(())
    }

    /// Discard one deterministic archive scratch alias from a prior attempt. The caller holds
    /// the object's name fence; reconciliation may already be locking or removing the alias.
    pub(crate) fn clear_archive_scratch(&self) -> std::io::Result<()> {
        match self.open_regular() {
            Ok(file) => {
                crate::try_lock_exclusive(&file)?;
                self.unlink_link(&file)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    #[cfg(test)]
    pub(crate) fn fixture(path: &Path) -> Self {
        Self {
            parent: Arc::new(crate::open_readonly_nofollow(path.parent().unwrap()).unwrap()),
            name: path.file_name().unwrap().to_str().unwrap().to_owned(),
        }
    }
}

pub(crate) struct AdmittedPaths {
    pub(crate) staging: AnchoredPath,
    /// Final metadata sidecar path (protocol 3 ordinary objects only).
    pub(crate) metadata_file: Option<AnchoredPath>,
    /// Temporary metadata sidecar alias (protocol 3 ordinary objects only).
    pub(crate) metadata_staging: Option<AnchoredPath>,
    pub(crate) final_file: AnchoredPath,
    pub(crate) spool: AnchoredPath,
    pub(crate) storage_path: StoragePath,
    pub(crate) lease: StorageIoLease,
}

/// Either a Writer-admitted multipart permit or a file-free ordinary object permit. Both name a
/// bounded plan and own live I/O; only the admission strength differs, and the backend treats the
/// names identically.
pub(crate) enum AdmittedPermit {
    Object(ObjectCreationPermit),
    Admitted(StorageCreationPermit),
}

impl AdmittedPermit {
    fn plan(&self) -> &StorageWritePlan {
        match self {
            Self::Object(permit) => permit.plan(),
            Self::Admitted(permit) => permit.plan(),
        }
    }

    fn into_parts(self) -> (StorageWritePlan, StorageIoLease) {
        match self {
            Self::Object(permit) => permit.into_parts(),
            Self::Admitted(permit) => permit.into_parts(),
        }
    }
}

impl From<ObjectCreationPermit> for AdmittedPermit {
    fn from(permit: ObjectCreationPermit) -> Self {
        Self::Object(permit)
    }
}

impl From<StorageCreationPermit> for AdmittedPermit {
    fn from(permit: StorageCreationPermit) -> Self {
        Self::Admitted(permit)
    }
}

impl AdmittedPaths {
    pub(crate) async fn open(
        root: &Path,
        permit: impl Into<AdmittedPermit>,
    ) -> Result<Self, BlobError> {
        Self::open_sampled(root, permit, None).await
    }

    /// Reopen the exact admitted names of an existing staged plan (for durable metadata
    /// finalization after staging validation). Never creates directories or files.
    pub(crate) async fn open_existing(
        root: &Path,
        plan: &StorageWritePlan,
        lease: StorageIoLease,
    ) -> Result<Self, BlobError> {
        plan.validate()
            .map_err(|error| BlobError::Io(error.to_string()))?;
        let operation = lease.try_child()?;
        let root = root.to_owned();
        let plan = plan.clone();
        tokio::task::spawn_blocking(move || {
            let _operation = operation;
            let root: File = open(
                &root,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| io_err(error.into()))?
            .into();
            let mut directories = HashMap::from([(String::new(), Arc::new(root))]);
            let mut staging = None;
            let mut metadata_file = None;
            let mut metadata_staging = None;
            let mut final_file = None;
            let mut spool = None;
            for intent in &plan.paths {
                let path =
                    open_existing_path(&mut directories, intent.path.as_str()).map_err(io_err)?;
                match intent.role {
                    StoragePathRole::Temporary => {
                        if intent
                            .path
                            .as_str()
                            .rsplit_once('/')
                            .is_some_and(|(_, name)| name.ends_with(".meta.tmp"))
                        {
                            metadata_staging = Some(path);
                        } else {
                            staging = Some(path);
                        }
                    }
                    StoragePathRole::Final => final_file = Some(path),
                    StoragePathRole::IndexSpool => spool = Some(path),
                    StoragePathRole::ObjectMetadata => metadata_file = Some(path),
                }
            }
            let final_file =
                final_file.ok_or_else(|| BlobError::Io("missing admitted final path".into()))?;
            Ok(Self {
                staging: staging.unwrap_or_else(|| final_file.clone()),
                metadata_file,
                metadata_staging,
                final_file,
                spool: spool.ok_or_else(|| BlobError::Io("missing admitted spool path".into()))?,
                storage_path: plan
                    .final_path()
                    .map_err(|error| BlobError::Io(error.to_string()))?
                    .clone(),
                lease,
            })
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))?
    }

    pub(crate) async fn open_sampled(
        root: &Path,
        permit: impl Into<AdmittedPermit>,
        timing: Option<Arc<ObjectWriteTimings>>,
    ) -> Result<Self, BlobError> {
        let permit = permit.into();
        permit
            .plan()
            .validate()
            .map_err(|error| BlobError::Io(error.to_string()))?;
        let (plan, lease) = permit.into_parts();
        let operation = lease.try_child()?;
        let root = root.to_owned();
        let queued_at = timing.as_ref().map(|_| Instant::now());
        tokio::task::spawn_blocking(move || {
            if let (Some(timing), Some(queued_at)) = (&timing, queued_at) {
                timing.record_elapsed(ObjectWriteStage::NamespaceQueue, queued_at.elapsed(), true);
            }
            let execution_timer = timing
                .as_ref()
                .map(|timing| timing.start(ObjectWriteStage::NamespaceExecution));
            let _operation = operation;
            let root: File = open(
                &root,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| io_err(error.into()))?
            .into();
            let mut directories = HashMap::from([(String::new(), Arc::new(root))]);
            let mut barriers = ParentBarriers::default();
            let mut staging = None;
            let mut metadata_file = None;
            let mut metadata_staging = None;
            let mut final_file = None;
            let mut spool = None;
            for intent in &plan.paths {
                let path = prepare_path(&mut directories, intent.path.as_str(), &mut barriers)
                    .map_err(io_err)?;
                match intent.role {
                    StoragePathRole::Temporary => {
                        if intent
                            .path
                            .as_str()
                            .rsplit_once('/')
                            .is_some_and(|(_, name)| name.ends_with(".meta.tmp"))
                        {
                            metadata_staging = Some(path);
                        } else {
                            staging = Some(path);
                        }
                    }
                    StoragePathRole::Final => final_file = Some(path),
                    StoragePathRole::IndexSpool => spool = Some(path),
                    StoragePathRole::ObjectMetadata => metadata_file = Some(path),
                }
            }
            // Complete every prepared parent barrier before any dependent file is created.
            barriers.sync(timing.as_deref()).map_err(io_err)?;
            let final_file =
                final_file.ok_or_else(|| BlobError::Io("missing admitted final path".into()))?;
            let paths = Self {
                staging: staging.unwrap_or_else(|| final_file.clone()),
                metadata_file,
                metadata_staging,
                final_file,
                spool: spool.ok_or_else(|| BlobError::Io("missing admitted spool path".into()))?,
                storage_path: plan
                    .final_path()
                    .map_err(|error| BlobError::Io(error.to_string()))?
                    .clone(),
                lease,
            };
            if let Some(timer) = execution_timer {
                timer.complete();
            }
            Ok(paths)
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))?
    }
}

/// Walk an existing plan path without creating any directory or file.
fn open_existing_path(
    directories: &mut HashMap<String, Arc<File>>,
    relative: &str,
) -> std::io::Result<AnchoredPath> {
    let mut components = relative.split('/').peekable();
    let mut prefix = String::new();
    let mut parent = directories.get("").expect("anchored root").clone();
    while let Some(name) = components.next() {
        if components.peek().is_none() {
            return Ok(AnchoredPath {
                parent,
                name: name.to_owned(),
            });
        }
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(name);
        if let Some(directory) = directories.get(&prefix) {
            parent = directory.clone();
            continue;
        }
        let child = Arc::new(open_directory(&parent, name, false)?);
        directories.insert(prefix.clone(), child.clone());
        parent = child;
    }
    Err(std::io::Error::other("empty admitted storage path"))
}

/// Open the existing directories for the exact validated archive data path and its one staging
/// alias. No directory can be created by an archive exchange.
pub(crate) fn archive_paths(
    root: &Path,
    path: &StoragePath,
    staging_name: &str,
) -> std::io::Result<(AnchoredPath, AnchoredPath)> {
    let root: File = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let staging = AnchoredPath {
        parent: Arc::new(open_directory(&root, ".staging", false)?),
        name: staging_name.to_owned(),
    };
    let mut directories = HashMap::from([(String::new(), Arc::new(root))]);
    let object = open_existing_path(&mut directories, path.as_str())?;
    Ok((object, staging))
}

fn prepare_path(
    directories: &mut HashMap<String, Arc<File>>,
    relative: &str,
    barriers: &mut ParentBarriers,
) -> std::io::Result<AnchoredPath> {
    let mut components = relative.split('/').peekable();
    let mut prefix = String::new();
    let mut parent = directories.get("").expect("anchored root").clone();
    while let Some(name) = components.next() {
        if components.peek().is_none() {
            return Ok(AnchoredPath {
                parent,
                name: name.to_owned(),
            });
        }
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(name);
        if let Some(directory) = directories.get(&prefix) {
            parent = directory.clone();
            continue;
        }
        // Existing does not imply durable: another creator may have failed its parent sync.
        // Record the barrier here and complete it in the same non-cancellable closure before
        // dependent creation; sibling directories share one parent fsync (ARCH 8.2).
        let child = prepare_directory(&parent, name, barriers)?;
        parent = Arc::new(child);
        directories.insert(prefix.clone(), parent.clone());
    }
    Err(std::io::Error::other("empty admitted storage path"))
}

/// Open an existing ordinary object file read/write through the same anchored boundary. Used only
/// by durable metadata finalization of an in-flight write holding its storage lease.
pub(crate) fn open_rw_file(root: &Path, path: &StoragePath) -> std::io::Result<File> {
    let components: Vec<_> = path.as_str().split('/').collect();
    if components.len() > 4
        || components
            .iter()
            .any(|name| matches!(*name, "" | "." | ".."))
    {
        return Err(std::io::Error::other("unsafe storage input path"));
    }
    let mut directory: File = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let device = fstat(&directory)?.st_dev;
    for (index, name) in components.iter().enumerate() {
        let last = index + 1 == components.len();
        let flags = if last {
            OFlags::RDWR | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC
        } else {
            OFlags::RDONLY
                | OFlags::NONBLOCK
                | OFlags::NOFOLLOW
                | OFlags::CLOEXEC
                | OFlags::DIRECTORY
        };
        let file = open_beneath(&directory, *name, flags, Mode::empty())?;
        let stat = fstat(&file)?;
        if stat.st_dev != device
            || (last && FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile)
        {
            return Err(std::io::Error::other("unsupported storage input file"));
        }
        if last {
            return Ok(file);
        }
        directory = file;
    }
    Err(std::io::Error::other("empty storage input path"))
}

/// Open a referenced input through the same no-follow, same-filesystem directory boundary.
pub(crate) fn read_file(root: &Path, path: &StoragePath) -> std::io::Result<File> {
    let components: Vec<_> = path.as_str().split('/').collect();
    if components.len() > 4
        || components
            .iter()
            .any(|name| matches!(*name, "" | "." | ".."))
    {
        return Err(std::io::Error::other("unsafe storage input path"));
    }
    let mut directory: File = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let device = fstat(&directory)?.st_dev;
    for (index, name) in components.iter().enumerate() {
        let last = index + 1 == components.len();
        let flags = OFlags::RDONLY
            | OFlags::NONBLOCK
            | OFlags::NOFOLLOW
            | OFlags::CLOEXEC
            | if last {
                OFlags::empty()
            } else {
                OFlags::DIRECTORY
            };
        let file = open_beneath(&directory, *name, flags, Mode::empty())?;
        let stat = fstat(&file)?;
        if stat.st_dev != device
            || (last && FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile)
        {
            return Err(std::io::Error::other("unsupported storage input file"));
        }
        if last {
            return Ok(file);
        }
        directory = file;
    }
    Err(std::io::Error::other("empty storage input path"))
}

/// Read one small existing file through the same no-follow boundary, refusing a non-regular
/// destination and enforcing a hard byte bound before allocating.
pub(crate) fn read_bounded(
    root: &Path,
    path: &StoragePath,
    max: usize,
) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let file = read_file(root, path)?;
    let len = fstat(&file)?.st_size;
    if len < 0 || len as u64 > max as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stored file exceeds its size bound",
        ));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    (&file).read_to_end(&mut bytes)?;
    if bytes.len() != len as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stored file changed while it was read",
        ));
    }
    Ok(bytes)
}

/// A completed exact unlink whose namespace barrier is still owed.
///
/// The caller must synchronize [`Self::parent`] before retiring the cleanup claim, then call
/// [`cleanup_prune`]. The open file description is retained so the inode cannot be reused before
/// the barrier and prune complete.
pub(crate) struct CleanupNamespace {
    parent: Arc<File>,
    chain: Vec<DirectoryLink>,
    file: Option<File>,
}

impl CleanupNamespace {
    /// The directory whose entry is now absent and must be synchronized.
    pub(crate) fn parent(&self) -> Arc<File> {
        self.parent.clone()
    }
}

/// Exact unlink, including an already-absent name, without the namespace barrier. The Writer has
/// already proved that this immutable path has no authoritative reference or active intent owner.
pub(crate) fn cleanup_unlink(root: &Path, path: &StoragePath) -> std::io::Result<CleanupNamespace> {
    let components: Vec<_> = path.as_str().split('/').collect();
    let root: File = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let mut parent = Arc::new(root);
    let mut chain = Vec::new();
    for (index, name) in components[..components.len() - 1].iter().enumerate() {
        let child = match open_directory(&parent, name, false) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(CleanupNamespace {
                    parent,
                    chain,
                    file: None,
                });
            }
            Err(error) => return Err(error),
        };
        let child = Arc::new(child);
        chain.push(DirectoryLink {
            parent,
            child: child.clone(),
            name: (*name).to_owned(),
            prunable: !(index == 0 && *name == ".staging")
                && !(index == 1 && components[0] == ".staging" && *name == "multipart"),
        });
        parent = child;
    }
    let name = components[components.len() - 1];
    let file = match open_beneath(
        &parent,
        name,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if let Some(file) = &file {
        let stat = fstat(file)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || stat.st_dev != fstat(&*parent)?.st_dev
            || stat.st_nlink != 1
        {
            return Err(std::io::Error::other("unsupported storage cleanup file"));
        }
        // Expired userspace ownership is never proof that optional kernel I/O has completed.
        // A live open-file-description lock keeps this cleanup retryable across process death.
        crate::try_lock_exclusive(file)?;
        let named = rustix::fs::statat(&*parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if named.st_dev != stat.st_dev || named.st_ino != stat.st_ino {
            return Err(std::io::Error::other(
                "storage cleanup file identity changed",
            ));
        }
        unlinkat(&*parent, name, AtFlags::empty())?;
        fail::fail_point!("blob_after_storage_unlink");
    }
    Ok(CleanupNamespace {
        parent,
        chain,
        file,
    })
}

/// Prune empty supported parents after [`CleanupNamespace::parent`] has been synchronized.
pub(crate) fn cleanup_prune(namespace: CleanupNamespace) -> std::io::Result<()> {
    let CleanupNamespace { chain, file, .. } = namespace;
    let result = prune(chain);
    drop(file);
    result
}

/// Unlink, synchronize and prune without sharing a barrier. Retained for tests that exercise the
/// standalone sequence.
#[cfg(test)]
pub(crate) fn cleanup(root: &Path, path: &StoragePath) -> std::io::Result<()> {
    let namespace = cleanup_unlink(root, path)?;
    sync_absence(&namespace.parent)?;
    cleanup_prune(namespace)
}

fn sync_absence(directory: &File) -> std::io::Result<()> {
    fail::fail_point!("blob_before_storage_dirsync", |_| Err(
        std::io::Error::other("injected storage directory sync failure")
    ));
    directory.sync_all()
}

struct DirectoryLink {
    parent: Arc<File>,
    child: Arc<File>,
    name: String,
    prunable: bool,
}

fn prune(chain: Vec<DirectoryLink>) -> std::io::Result<()> {
    prune_with(chain, || {})
}

fn prune_with(
    chain: Vec<DirectoryLink>,
    mut before_exclusive: impl FnMut(),
) -> std::io::Result<()> {
    for link in chain.into_iter().rev() {
        if !link.prunable {
            break;
        }
        // Release shared ownership explicitly: finite competing cleanups must not all fail an
        // upgrade while retaining their shared locks, then retire the last debt without pruning.
        // The parent stays shared-locked. Revalidate the child after obtaining exclusive ownership.
        rustix::fs::flock(&*link.child, rustix::fs::FlockOperation::Unlock)?;
        before_exclusive();
        match crate::try_lock_exclusive(&link.child) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error),
        }
        match rustix::fs::statat(&*link.parent, link.name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
            Ok(named) => {
                let expected = fstat(&*link.child)?;
                if named.st_dev != expected.st_dev
                    || named.st_ino != expected.st_ino
                    || FileType::from_raw_mode(named.st_mode) != FileType::Directory
                {
                    return Err(std::io::Error::other(
                        "storage cleanup directory identity changed",
                    ));
                }
                match unlinkat(&*link.parent, link.name.as_str(), AtFlags::REMOVEDIR) {
                    Ok(()) | Err(rustix::io::Errno::NOENT) => {}
                    Err(rustix::io::Errno::NOTEMPTY | rustix::io::Errno::EXIST) => break,
                    Err(error) => return Err(error.into()),
                }
            }
            Err(rustix::io::Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
        }
        sync_absence(&link.parent)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::storage::{
        PlannedStorageWrite, StorageAdmission, StorageCleanup, StorageToken, StorageWritePlan,
        StorageWriteTarget, io::StorageIoWatch,
    };
    use cairn_types::{BucketName, ObjectKey, Timestamp, VersionId, traits::BlobStore};

    #[test]
    fn sampled_namespace_records_each_required_parent_barrier() {
        let root = tempfile::tempdir().unwrap();
        let timings = ObjectWriteTimings::default();
        for _ in 0..2 {
            let root_file = Arc::new(crate::open_readonly_nofollow(root.path()).unwrap());
            let mut directories = HashMap::from([(String::new(), root_file)]);
            let mut barriers = ParentBarriers::default();
            prepare_path(&mut directories, "bucket/new-file", &mut barriers).unwrap();
            barriers.sync(Some(&timings)).unwrap();
        }
        let samples = timings.drain();
        assert_eq!(samples.len(), 2);
        assert!(samples.iter().all(|sample| {
            sample.stage == ObjectWriteStage::NamespaceParentSync && sample.completed
        }));
        assert!(root.path().join("bucket").is_dir());
    }

    #[tokio::test]
    async fn admitted_object_shares_one_root_barrier_across_sibling_directories() {
        let root = tempfile::tempdir().unwrap();
        let timing = Arc::new(ObjectWriteTimings::default());
        for _ in 0..2 {
            let (_, mut watch, permit) = admitted();
            let paths = AdmittedPaths::open_sampled(root.path(), permit, Some(timing.clone()))
                .await
                .unwrap();
            assert!(root.path().join(".staging").is_dir());
            assert!(root.path().join("bucket").is_dir());
            drop(paths);
            watch.quiescent().await;
        }
        let samples = timing.drain();
        assert_eq!(
            samples
                .iter()
                .filter(|sample| sample.stage == ObjectWriteStage::NamespaceParentSync)
                .count(),
            2,
            "one data-root barrier must cover both sibling directory entries, including EEXIST"
        );
        assert!(samples.iter().all(|sample| sample.completed));
    }

    #[tokio::test]
    async fn concurrent_admitted_objects_each_complete_one_root_barrier() {
        let root = tempfile::tempdir().unwrap();
        let timing = Arc::new(ObjectWriteTimings::default());
        let root_path = root.path().to_owned();
        let opens = (0..16).map(|_| {
            let (_, mut watch, permit) = admitted();
            let timing = timing.clone();
            let root_path = root_path.clone();
            async move {
                let paths = AdmittedPaths::open_sampled(&root_path, permit, Some(timing))
                    .await
                    .unwrap();
                assert!(paths.final_file.parent.metadata().unwrap().is_dir());
                drop(paths);
                watch.quiescent().await;
            }
        });
        futures_util::future::join_all(opens).await;
        let samples = timing.drain();
        assert_eq!(
            samples
                .iter()
                .filter(|sample| sample.stage == ObjectWriteStage::NamespaceParentSync)
                .count(),
            16
        );
        assert!(samples.iter().all(|sample| sample.completed));
    }

    #[tokio::test]
    async fn admitted_part_keeps_parent_before_child_barriers() {
        let root = tempfile::tempdir().unwrap();
        let timing = Arc::new(ObjectWriteTimings::default());
        let (_, mut watch, permit) = admitted_target(StorageWriteTarget::Part {
            upload_id: cairn_types::UploadId::generate(),
            part_number: 1,
            reservation_id: StorageToken::generate().as_str().to_owned(),
        });
        let paths = AdmittedPaths::open_sampled(root.path(), permit, Some(timing.clone()))
            .await
            .unwrap();
        assert!(paths.final_file.parent.metadata().unwrap().is_dir());
        drop(paths);
        watch.quiescent().await;
        let samples = timing.drain();
        assert_eq!(
            samples
                .iter()
                .filter(|sample| sample.stage == ObjectWriteStage::NamespaceParentSync)
                .count(),
            3,
            "root, .staging and multipart require barriers before descendants"
        );
        assert!(samples.iter().all(|sample| sample.completed));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn anchored_open_rejects_symlinks_and_parent_escape() {
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path().join("root");
        let outside = tree.path().join("outside");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("sentinel"), b"preserve").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
        let directory = crate::open_readonly_nofollow(&root).unwrap();
        for path in ["link/sentinel", "../outside/sentinel"] {
            assert!(open_beneath(&directory, path, OFlags::RDONLY, Mode::empty()).is_err());
        }
        assert_eq!(
            std::fs::read(outside.join("sentinel")).unwrap(),
            b"preserve"
        );
    }

    #[tokio::test]
    async fn initialization_rejects_symlinks_without_mutating_their_targets() {
        for component in ["root", ".staging", ".staging/multipart"] {
            let tree = tempfile::tempdir().unwrap();
            let root = tree.path().join("root");
            let outside = tree.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            std::fs::write(outside.join("sentinel"), b"preserve").unwrap();
            let link = if component == "root" {
                root.clone()
            } else {
                let link = root.join(component);
                std::fs::create_dir_all(link.parent().unwrap()).unwrap();
                link
            };
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            assert!(
                crate::LocalBlobStore::open(&root, cairn_types::testing::fixture_storage_io())
                    .await
                    .is_err(),
                "accepted symlink at {component}"
            );
            assert!(
                std::fs::symlink_metadata(link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 1);
            assert_eq!(
                std::fs::read(outside.join("sentinel")).unwrap(),
                b"preserve"
            );
        }
    }

    #[tokio::test]
    async fn initialization_creates_only_the_final_root_and_known_staging_children() {
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path().join("root");
        let store = crate::LocalBlobStore::open(&root, cairn_types::testing::fixture_storage_io())
            .await
            .unwrap();
        assert!(root.join(".staging/multipart").is_dir());
        drop(store);
        let missing_ancestor = tree.path().join("missing/root");
        assert!(
            crate::LocalBlobStore::open(
                &missing_ancestor,
                cairn_types::testing::fixture_storage_io()
            )
            .await
            .is_err()
        );
        assert!(!tree.path().join("missing").exists());
    }

    /// Run this test executable as root with `--ignored --exact` and this test's full name.
    /// It reexecutes in a private mount namespace before installing any temporary bind mount.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires permission to create a private mount namespace and bind mounts"]
    fn same_device_bind_mounts_are_rejected_for_creation_reads_and_cleanup() {
        const CHILD: &str = "CAIRN_TEST_NAMESPACE_BIND_MOUNT_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new("unshare")
                .args(["--mount", "--propagation", "private"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "namespace::tests::same_device_bind_mounts_are_rejected_for_creation_reads_and_cleanup",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(result.success(), "private bind-mount regression failed");
            return;
        }
        struct Mount(std::path::PathBuf);
        impl Drop for Mount {
            fn drop(&mut self) {
                assert!(
                    std::process::Command::new("umount")
                        .arg(&self.0)
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
        fn mount(source: &Path, target: &Path) -> Mount {
            assert!(
                std::process::Command::new("mount")
                    .arg("--bind")
                    .arg(source)
                    .arg(target)
                    .status()
                    .unwrap()
                    .success()
            );
            Mount(target.to_owned())
        }
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path().join("root");
        let outside = tree.path().join("outside");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let mounted = root.join("bucket");
        std::fs::create_dir(&mounted).unwrap();
        std::fs::write(outside.join("sentinel"), b"preserve").unwrap();
        let directory = Arc::new(crate::open_readonly_nofollow(&root).unwrap());
        {
            let _mount = mount(&outside, &mounted);
            let weak_open: File = rustix::fs::openat(
                &*directory,
                "bucket",
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
            )
            .unwrap()
            .into();
            assert_eq!(
                fstat(&weak_open).unwrap().st_dev,
                fstat(&*directory).unwrap().st_dev
            );
            let mut directories = HashMap::from([(String::new(), directory.clone())]);
            let mut barriers = ParentBarriers::default();
            assert_eq!(
                prepare_path(&mut directories, "bucket/new-file", &mut barriers)
                    .unwrap_err()
                    .raw_os_error(),
                Some(rustix::io::Errno::XDEV.raw_os_error())
            );
            let path = StoragePath::from_string("bucket/sentinel".into());
            assert_eq!(
                read_file(&root, &path).unwrap_err().raw_os_error(),
                Some(rustix::io::Errno::XDEV.raw_os_error())
            );
            assert_eq!(
                cleanup(&root, &path).unwrap_err().raw_os_error(),
                Some(rustix::io::Errno::XDEV.raw_os_error())
            );
            assert!(!outside.join("new-file").exists());
            assert_eq!(
                std::fs::read(outside.join("sentinel")).unwrap(),
                b"preserve"
            );
        }
        let leaf = mounted.join("sentinel");
        std::fs::write(&leaf, b"original").unwrap();
        {
            let _mount = mount(&outside.join("sentinel"), &leaf);
            let path = StoragePath::from_string("bucket/sentinel".into());
            assert_eq!(
                read_file(&root, &path).unwrap_err().raw_os_error(),
                Some(rustix::io::Errno::XDEV.raw_os_error())
            );
            assert_eq!(
                cleanup(&root, &path).unwrap_err().raw_os_error(),
                Some(rustix::io::Errno::XDEV.raw_os_error())
            );
            assert_eq!(
                std::fs::read(outside.join("sentinel")).unwrap(),
                b"preserve"
            );
        }
        assert_eq!(std::fs::read(leaf).unwrap(), b"original");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for component in [".staging", ".staging/multipart"] {
            let mounted = root.join(component);
            std::fs::create_dir_all(&mounted).unwrap();
            let _mount = mount(&outside, &mounted);
            assert!(
                runtime
                    .block_on(crate::LocalBlobStore::open(
                        &root,
                        cairn_types::testing::fixture_storage_io(),
                    ))
                    .is_err(),
                "initialization accepted bind mount at {component}"
            );
            assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 1);
            assert_eq!(
                std::fs::read(outside.join("sentinel")).unwrap(),
                b"preserve"
            );
        }
        // A mount at the explicitly configured root remains a supported deployment layout.
        let configured_mount = tree.path().join("configured-mount");
        std::fs::create_dir(&configured_mount).unwrap();
        let _mount = mount(&outside, &configured_mount);
        let store = runtime
            .block_on(crate::LocalBlobStore::open(
                &configured_mount,
                cairn_types::testing::fixture_storage_io(),
            ))
            .unwrap();
        assert!(configured_mount.join(".staging/multipart").is_dir());
        drop(store);
    }

    fn admitted() -> (StorageWritePlan, StorageIoWatch, StorageCreationPermit) {
        admitted_target(StorageWriteTarget::Object {
            key: ObjectKey::parse("key").unwrap(),
            version_id: VersionId::null(),
            row_id: StorageToken::generate().as_str().to_owned(),
        })
    }

    fn admitted_target(
        target: StorageWriteTarget,
    ) -> (StorageWritePlan, StorageIoWatch, StorageCreationPermit) {
        let planned = PlannedStorageWrite::new(
            BucketName::parse("bucket").unwrap(),
            StorageToken::generate(),
            target,
        )
        .unwrap();
        let plan = planned.plan().clone();
        let (watch, lease) =
            StorageIoWatch::new(plan.attempt.clone(), plan.generation.clone(), Arc::new(()));
        let permit = planned
            .admit(StorageAdmission::Granted(Box::new(plan.clone())), lease)
            .unwrap();
        (plan, watch, permit)
    }

    fn claim(plan: &StorageWritePlan, path: StoragePath) -> StorageCleanup {
        StorageCleanup {
            id: StorageToken::generate(),
            bucket: plan.bucket.clone(),
            path,
            quota_debt_id: None,
            claim_token: StorageToken::generate(),
            generation: plan.generation.clone(),
            lease_until: Timestamp(1000),
        }
    }

    fn cleanup_lease(claim: &StorageCleanup) -> StorageIoLease {
        StorageIoWatch::new(claim.id.clone(), claim.generation.clone(), Arc::new(())).1
    }

    fn probe_lease(plan: &StorageWritePlan) -> StorageIoLease {
        StorageIoWatch::new(plan.attempt.clone(), plan.generation.clone(), Arc::new(())).1
    }

    #[tokio::test]
    async fn prepared_completion_and_part_survive_cleanup_of_the_last_old_file() {
        let targets = [
            StorageWriteTarget::Completion {
                upload_id: cairn_types::UploadId::generate(),
                claim_token: StorageToken::generate().as_str().to_owned(),
                key: ObjectKey::parse("key").unwrap(),
                version_id: VersionId::null(),
                row_id: StorageToken::generate().as_str().to_owned(),
            },
            StorageWriteTarget::Part {
                upload_id: cairn_types::UploadId::generate(),
                part_number: 2,
                reservation_id: StorageToken::generate().as_str().to_owned(),
            },
        ];
        for target in targets {
            let root = tempfile::tempdir().unwrap();
            let store = crate::LocalBlobStore::open(
                root.path(),
                cairn_types::testing::fixture_storage_io(),
            )
            .await
            .unwrap();
            let is_part = matches!(target, StorageWriteTarget::Part { .. });
            let (plan, mut watch, permit) = admitted_target(target);
            let final_path = plan.final_path().unwrap().clone();
            let relative_parent = final_path.as_str().rsplit_once('/').unwrap().0;
            let old_name = if is_part {
                "00001-old".to_owned()
            } else {
                StorageToken::generate().as_str().to_owned()
            };
            let old_path = StoragePath::from_string(format!("{relative_parent}/{old_name}"));
            std::fs::create_dir_all(root.path().join(relative_parent)).unwrap();
            std::fs::write(root.path().join(old_path.as_str()), b"old").unwrap();
            let paths = AdmittedPaths::open(root.path(), permit).await.unwrap();

            let old_cleanup = claim(&plan, old_path);
            store
                .cleanup_storage(&old_cleanup, cleanup_lease(&old_cleanup))
                .await
                .unwrap();
            assert!(root.path().join(relative_parent).is_dir());
            let mut staged = crate::staging::Staging::create(
                paths.staging.clone(),
                false,
                None,
                paths.lease.try_child().unwrap(),
            )
            .await
            .unwrap();
            staged.write_all(b"new").await.unwrap();
            if is_part {
                staged.fsync_in_place().await.unwrap();
            } else {
                staged.commit(&paths.final_file).await.unwrap();
            }
            paths.final_file.parent.sync_all().unwrap();
            assert_eq!(
                std::fs::read(root.path().join(final_path.as_str())).unwrap(),
                b"new"
            );
            drop(paths);
            watch.quiescent().await;

            let new_cleanup = claim(&plan, final_path.clone());
            store
                .cleanup_storage(&new_cleanup, cleanup_lease(&new_cleanup))
                .await
                .unwrap();
            assert!(!root.path().join(relative_parent).exists());
        }
    }

    #[tokio::test]
    async fn detached_rename_keeps_the_directory_fence_until_its_actual_job_finishes() {
        use futures_util::FutureExt;
        use std::io::Write;

        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap();
        let (plan, mut watch, permit) = admitted();
        let paths = AdmittedPaths::open(root.path(), permit).await.unwrap();
        let old_path =
            StoragePath::from_string(format!("bucket/{}", StorageToken::generate().as_str()));
        std::fs::write(root.path().join(old_path.as_str()), b"old").unwrap();
        let mut file = paths.staging.create_new().unwrap();
        file.write_all(b"late rename").unwrap();
        let owner = crate::owned_file::FileOwner::new(file, paths.lease.try_child().unwrap());
        let source = paths.staging.clone();
        let destination = paths.final_file.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            owner
                .run(move |file| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    file.sync_data()?;
                    source.rename_to(&destination)?;
                    destination.parent.sync_all()
                })
                .await
        });
        entered_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        watch.cancel();
        drop(paths);
        assert!(watch.quiescent().now_or_never().is_none());

        let old_cleanup = claim(&plan, old_path);
        store
            .cleanup_storage(&old_cleanup, cleanup_lease(&old_cleanup))
            .await
            .unwrap();
        assert!(root.path().join("bucket").is_dir());
        release_tx.send(()).unwrap();
        watch.quiescent().await;
        assert_eq!(
            std::fs::read(root.path().join(plan.final_path().unwrap().as_str())).unwrap(),
            b"late rename"
        );
        let final_cleanup = claim(&plan, plan.final_path().unwrap().clone());
        store
            .cleanup_storage(&final_cleanup, cleanup_lease(&final_cleanup))
            .await
            .unwrap();
        assert!(!root.path().join("bucket").exists());
    }

    #[test]
    fn shared_lock_waiter_rejects_a_pruned_descriptor_before_reopening_the_name() {
        for replace in [false, true] {
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join("bucket")).unwrap();
            let parent = Arc::new(crate::open_readonly_nofollow(root.path()).unwrap());
            let old = open_beneath(
                &parent,
                "bucket",
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
            )
            .unwrap();
            let old_inode = fstat(&old).unwrap().st_ino;
            // Keep the removed inode allocated while checking that reopen chose a new one.
            let _old_identity = old.try_clone().unwrap();
            let pruning = open_beneath(
                &parent,
                "bucket",
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
            )
            .unwrap();
            crate::try_lock_exclusive(&pruning).unwrap();
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let waiting_parent = parent.clone();
            let waiter = std::thread::spawn(move || {
                entered_tx.send(()).unwrap();
                assert!(
                    lock_linked_directory(&waiting_parent, "bucket", old)
                        .unwrap()
                        .is_none()
                );
                open_directory(&waiting_parent, "bucket", true).unwrap()
            });
            entered_rx.recv().unwrap();
            unlinkat(&*parent, "bucket", AtFlags::REMOVEDIR).unwrap();
            if replace {
                mkdirat(&*parent, "bucket", Mode::from_bits_truncate(0o700)).unwrap();
            }
            parent.sync_all().unwrap();
            drop(pruning);
            let linked = waiter.join().unwrap();
            let named = rustix::fs::statat(&*parent, "bucket", AtFlags::SYMLINK_NOFOLLOW).unwrap();
            assert_ne!(fstat(&linked).unwrap().st_ino, old_inode);
            assert_eq!(fstat(&linked).unwrap().st_ino, named.st_ino);
        }
    }

    #[test]
    fn concurrent_pruners_stop_on_shared_descendants_then_prune_after_release() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("bucket/ab")).unwrap();
        let root_file = Arc::new(crate::open_readonly_nofollow(root.path()).unwrap());
        let chain = || {
            let bucket = Arc::new(open_directory(&root_file, "bucket", false).unwrap());
            let leaf = Arc::new(open_directory(&bucket, "ab", false).unwrap());
            vec![
                DirectoryLink {
                    parent: root_file.clone(),
                    child: bucket.clone(),
                    name: "bucket".into(),
                    prunable: true,
                },
                DirectoryLink {
                    parent: bucket,
                    child: leaf,
                    name: "ab".into(),
                    prunable: true,
                },
            ]
        };
        let first = chain();
        let second = chain();
        prune(first).unwrap();
        assert!(root.path().join("bucket/ab").is_dir());
        prune(second).unwrap();
        assert!(!root.path().join("bucket").exists());
    }

    #[test]
    fn competing_session_pruners_release_shared_fences_and_remove_the_final_directory() {
        const PRUNERS: usize = 8;
        let root = tempfile::tempdir().unwrap();
        let upload = StorageToken::generate();
        let session = format!(".staging/multipart/{}", upload.as_str());
        std::fs::create_dir_all(root.path().join(&session)).unwrap();
        let root_file = Arc::new(crate::open_readonly_nofollow(root.path()).unwrap());
        let chains: Vec<_> = (0..PRUNERS)
            .map(|_| {
                let staging = Arc::new(open_directory(&root_file, ".staging", false).unwrap());
                let multipart = Arc::new(open_directory(&staging, "multipart", false).unwrap());
                let directory =
                    Arc::new(open_directory(&multipart, upload.as_str(), false).unwrap());
                vec![
                    DirectoryLink {
                        parent: root_file.clone(),
                        child: staging.clone(),
                        name: ".staging".into(),
                        prunable: false,
                    },
                    DirectoryLink {
                        parent: staging,
                        child: multipart.clone(),
                        name: "multipart".into(),
                        prunable: false,
                    },
                    DirectoryLink {
                        parent: multipart,
                        child: directory,
                        name: upload.as_str().to_owned(),
                        prunable: true,
                    },
                ]
            })
            .collect();
        let released = std::sync::Barrier::new(PRUNERS + 1);
        let resume = std::sync::Barrier::new(PRUNERS + 1);
        std::thread::scope(|scope| {
            let jobs: Vec<_> = chains
                .into_iter()
                .map(|chain| {
                    scope.spawn(|| {
                        prune_with(chain, || {
                            released.wait();
                            resume.wait();
                        })
                    })
                })
                .collect();
            released.wait();
            let probe = crate::open_readonly_nofollow(&root.path().join(&session)).unwrap();
            let unlocked = crate::try_lock_exclusive(&probe);
            drop(probe);
            resume.wait();
            unlocked
                .expect("every contender must release its shared fence before trying exclusive");
            for job in jobs {
                job.join().unwrap().unwrap();
            }
        });
        assert!(!root.path().join(session).exists());
        assert!(root.path().join(".staging/multipart").is_dir());
    }

    #[tokio::test]
    async fn cleanup_and_quiescence_refuse_a_lingering_open_file_description() {
        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap();
        let (plan, mut watch, permit) = admitted();
        let paths = AdmittedPaths::open(root.path(), permit).await.unwrap();
        let file = paths.staging.create_new().unwrap();
        // Model the kernel retaining an open file description after userspace closes its handle.
        // This is an actual flock test, not a process-kill or power-loss test.
        let lingering = file.try_clone().unwrap();
        drop(file);
        drop(paths);
        watch.quiescent().await;
        let cleanup = claim(&plan, plan.paths[0].path.clone());
        assert!(
            store
                .confirm_storage_quiescence(&plan, probe_lease(&plan))
                .await
                .is_err()
        );
        assert!(
            store
                .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
                .await
                .is_err()
        );
        assert!(root.path().join(cleanup.path.as_str()).exists());
        drop(lingering);
        store
            .confirm_storage_quiescence(&plan, probe_lease(&plan))
            .await
            .unwrap();
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
        assert!(!root.path().join(cleanup.path.as_str()).exists());
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn symlinked_parent_is_rejected_without_creating_an_external_file() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), root.path().join(".staging")).unwrap();
        let (_, mut watch, permit) = admitted();
        assert!(AdmittedPaths::open(root.path(), permit).await.is_err());
        watch.quiescent().await;
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
        assert!(
            std::fs::symlink_metadata(root.path().join(".staging"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[tokio::test]
    async fn rename_preserves_an_existing_destination_and_cleanup_preserves_unknown_entries() {
        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap();
        let (plan, mut watch, permit) = admitted();
        let paths = AdmittedPaths::open(root.path(), permit).await.unwrap();
        let final_path = root.path().join(plan.final_path().unwrap().as_str());
        std::fs::write(&final_path, b"existing").unwrap();
        let file = paths.staging.create_new().unwrap();
        assert!(paths.staging.rename_to(&paths.final_file).is_err());
        assert_eq!(std::fs::read(&final_path).unwrap(), b"existing");
        drop(file);
        drop(paths);
        watch.quiescent().await;
        let unknown = root.path().join("bucket/operator-note");
        std::fs::write(&unknown, b"preserve").unwrap();
        let cleanup = claim(&plan, plan.final_path().unwrap().clone());
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
        assert!(unknown.exists());
        assert!(!final_path.exists());
    }

    #[tokio::test]
    async fn exact_cleanup_prunes_only_empty_supported_parents_and_retries_absence() {
        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap();
        let (plan, _, permit) = admitted();
        drop(permit);
        let id = StorageToken::generate();
        let path =
            StoragePath::from_string(format!("bucket/{}/{}", &id.as_str()[..2], id.as_str()));
        let absolute = root.path().join(path.as_str());
        std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
        std::fs::write(&absolute, b"debt").unwrap();
        let cleanup = claim(&plan, path);
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
        assert!(!root.path().join("bucket").exists());
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
        assert!(root.path().join(".staging/multipart").exists());
    }

    /// Four claims into one directory unlink, complete the shared absence barrier and prune in
    /// that order. This pins the split unlink/barrier/prune composition under concurrency.
    #[tokio::test]
    async fn concurrent_cleanups_share_the_absence_barrier_and_prune_once() {
        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap()
                .with_io_uring(false);
        std::fs::create_dir(root.path().join("bucket")).unwrap();
        let mut claims = Vec::new();
        for _ in 0..4 {
            let (plan, _watch, permit) = admitted();
            drop(permit);
            let path = plan.final_path().unwrap().clone();
            std::fs::write(root.path().join(path.as_str()), b"debt").unwrap();
            claims.push(claim(&plan, path));
        }
        let results = futures_util::future::join_all(
            claims
                .iter()
                .map(|claim| store.cleanup_storage(claim, cleanup_lease(claim))),
        )
        .await;
        assert!(
            results.into_iter().all(|result| result.is_ok()),
            "every concurrent cleanup must complete its own claim"
        );
        assert!(
            !root.path().join("bucket").exists(),
            "the last absence barrier must precede the prune of the now-empty directory"
        );
    }

    #[tokio::test]
    async fn an_unconsumed_cleanup_result_releases_its_descriptors_and_retries() {
        let root = tempfile::tempdir().unwrap();
        let path = StoragePath::from_string("bucket/ab/object".into());
        let absolute = root.path().join(path.as_str());
        std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
        std::fs::write(&absolute, b"debt").unwrap();

        // The blocking unlink completes, but the caller is cancelled before it consumes the
        // result. Dropping the completed value must release its directory/file descriptors and
        // leave the debt claim retryable: the name is absent and no barrier was faked.
        let root_path = root.path().to_path_buf();
        let unlink_path = path.clone();
        let completed =
            tokio::task::spawn_blocking(move || cleanup_unlink(&root_path, &unlink_path))
                .await
                .unwrap()
                .unwrap();
        assert!(!absolute.exists(), "the exact unlink removed the name");
        drop(completed);

        // Retry: exact absence, then the caller-owned barrier and prune.
        let root_path = root.path().to_path_buf();
        let retry = tokio::task::spawn_blocking(move || cleanup_unlink(&root_path, &path))
            .await
            .unwrap()
            .unwrap();
        retry.parent().sync_all().unwrap();
        cleanup_prune(retry).unwrap();
        assert!(!root.path().join("bucket").exists());
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn unlink_without_namespace_sync_is_retryable_even_when_the_name_is_absent() {
        let _scenario = fail::FailScenario::setup();
        let root = tempfile::tempdir().unwrap();
        let store =
            crate::LocalBlobStore::open(root.path(), cairn_types::testing::fixture_storage_io())
                .await
                .unwrap();
        let (plan, _, permit) = admitted();
        drop(permit);
        let path = plan.final_path().unwrap().clone();
        let absolute = root.path().join(path.as_str());
        std::fs::create_dir(absolute.parent().unwrap()).unwrap();
        std::fs::write(&absolute, b"debt").unwrap();
        let cleanup = claim(&plan, path);
        fail::cfg("blob_before_coalesced_dirsync", "return").unwrap();
        assert!(
            store
                .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
                .await
                .is_err()
        );
        assert!(!absolute.exists());
        assert!(
            store
                .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
                .await
                .is_err()
        );
        fail::remove("blob_before_coalesced_dirsync");
        store
            .cleanup_storage(&cleanup, cleanup_lease(&cleanup))
            .await
            .unwrap();
        assert!(!root.path().join("bucket").exists());
    }
}
