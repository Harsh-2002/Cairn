# Backup and Restore

Cairn's supported snapshot format is deliberately narrow: **one local SQLite metadata database**
(`CAIRN_META_BACKEND=sqlite`, `CAIRN_META_SHARDS=1`) and its POSIX blob tree. The command refuses
libSQL, Turso, and sharded SQLite instead of producing a partial backup.
The refusal identifies the required topology without printing configured environment values.

Both operations are **offline**. Stop the server first; `cairn backup`, `cairn restore`, `serve`,
and every other node-local command take the same non-waiting advisory locks over the data root and
database identity. A command fails if another Cairn process owns either half. Also stop any
external SQLite or filesystem tool, because it does not participate in Cairn's locks.

## Backup

Choose an empty destination outside `CAIRN_DATA_DIR`, then run:

```sh
systemctl stop cairn
cairn backup /backup/cairn-2026-07-29
systemctl start cairn
```

The command:

1. verifies the canonical single-SQLite topology and exclusive node lock;
2. performs a non-waiting truncating WAL checkpoint and refuses a pinned reader/writer;
3. creates the metadata image with SQLite `VACUUM INTO`—the live database file is never raw-copied;
4. runs `PRAGMA integrity_check` and `PRAGMA foreign_key_check` on that image;
5. durably copies committed object blobs and active multipart-part files, excluding transient
   `.staging/*.tmp`, SQLite sidecars, and Cairn lock files. A `<uuid>.meta` sidecar is part of its
   object and is copied with its data file, and a plaintext object's metadata is inside the data
   file. For a **completed multipart object** that companion is a v3 record carrying the exact part
   layout and BLAKE3 baseline; the data file holds only assembled bytes, so the sidecar is what keeps
   `GET`/`HEAD ?partNumber` and the integrity baseline answerable after a rebuild; and
6. streams every `object_versions.storage_path` and `multipart_parts.storage_path` from the
   snapshot and verifies that the corresponding regular file exists; then
7. writes `manifest.json` last, after all earlier files and directories are synced.

The snapshot has a fixed, self-contained layout:

```text
manifest.json       completion marker; written last
metadata.sqlite3    sidecar-free SQLite image
blobs/              committed buckets plus .staging/multipart
```

Manifest format version 1 records `complete: true`, creation time and Cairn version, the
`sqlite`/one-shard topology, applied schema version, database filename/size/SHA-256, and blob-layout
version. A directory without that final manifest is an incomplete snapshot, even if some files are
present. The manifest does not list multipart reservations or cleanup debt: those bookkeeping
rows, including protocol-2 storage intents and exact cleanup debt, intentionally may precede or
outlive a file; `multipart_parts.storage_path` remains the
authoritative required-present staging reference.

The destination must be empty so files from an older generation cannot masquerade as part of the
new snapshot. Source and destination trees may not overlap.

The **master key is deliberately excluded**. Store `CAIRN_MASTER_KEY` or the complete
`CAIRN_MASTER_KEY_RING` separately in the secret manager and backup system. A database-and-blob
snapshot without the required key material is intentionally unreadable. Preserve the service's
effective `CAIRN_*` environment separately as well, including any environment-defined replication
targets and their credentials; restoring database rows does not recreate that external configuration.

## Restore

For an experimental archive, the offline snapshot includes each local payload and its
placement receipt. A cold-only source requires access to the configured archive during
**backup**: Cairn downloads the exact version into the snapshot tree, leaving the source stub
intact. Missing, truncated, mismatched or corrupt payloads prevent manifest publication.
Backup and restore verify the inline metadata, identity, length and BLAKE3
digest. A fresh restore detaches remote placement and returns these versions to `STANDARD`.
This lets the restored node read its own bytes without contacting or controlling the original
archive. Reconfigure the archive target only when the restored lifecycle rules should run.

If a permanent delete committed before the physical unlink, the snapshot omits the leftover
archive stub only when exact cleanup debt establishes that no live object, part, intent or
staging reservation owns that path. The source files and cleanup journal are unchanged.
Unexplained or mismatched stubs still prevent manifest publication.

Restore only a directory produced by `cairn backup`, with the server stopped and the original
master-key material available:

```sh
systemctl stop cairn
cairn restore /backup/cairn-2026-07-29
systemctl start cairn
```

Before changing the target, restore requires the final manifest, rejects an unsupported format,
topology, blob layout, schema newer than the running binary, or unsupported storage-protocol state,
and verifies the database's exact size and SHA-256. It rejects snapshot `metadata.sqlite3-wal`, `-shm`, and `-journal` sidecars rather
than silently ignoring them, runs SQLite integrity/foreign-key checks, verifies every referenced
object and multipart-part file, and rejects symlinks, special nodes, and top-level regular files in
`blobs/`.

The database is copied to a synced, target-owned sibling and checked against the manifest again.
Before publication, restore applies the existing read-only master-key identity and retirement
checks to that staged database. A conflicting recorded key binding, unsafe removal of an older
key, or failed metadata read refuses restore without replacing the old target. Legacy images
without recorded key bindings retain the existing startup policy; this check is not a full
decryption audit.

The staged database's canonical Writer then commits a fresh storage generation, clears copied
coverage and cleanup claims, and preserves authoritative rows, unfinished intents, exact cleanup
debt and quota. After checkpointing and closing every staged connection, restore synchronizes the
main file, removes its exact sidecars and synchronizes the directory. A private receipt binds the
prepared image's size, SHA-256 and expected recovery state; publication validates this receipt.
The prepared bytes intentionally differ from the snapshot image. The original snapshot database
and manifest remain unchanged. Finalized-image validation is immutable and read-only, so it does
not recreate WAL/SHM sidecars after the Writer has closed.

If the old target generation has an exact WAL, SHM, or rollback-journal sidecar, Cairn first opens
that generation through its canonical Writer, checkpoints and closes every owned SQLite
connection, syncs the old main file, removes the exact sidecars, and syncs the parent directory.
Only then can the atomic rename publish the staged image. Therefore a crash immediately before the
rename reopens a complete old generation, while a crash immediately after it reopens only the new
generation with fresh storage ownership already durable. Immutable blobs are copied before the metadata rename with no-replace publication:
an existing target path is reused only when a no-follow, byte-for-byte comparison proves it
identical to the snapshot, while a different collision aborts restore without changing the old
inode. A new path is staged and synced, then published with an atomic hard link; an
`AlreadyExists` race is re-opened no-follow and subjected to the same identity rule rather than
replaced. A snapshot with an unfinished baseline preserves its legacy-accounting hold. Restore
publishes the prepared image with fresh ownership, then returns an explicit `storage-baseline`
requirement without reconciling or releasing held quota. For an unheld snapshot, reconciliation
runs while the exclusive node lock remains held; target-side blobs not
referenced by restored metadata are reclaimed, except exact data/`.meta` pairs whose metadata
failed the restored index rebuild (reported and protected exactly as at startup). Any non-zero
reconciliation error count makes restore fail even when the reconciliation call itself returned a
report, matching the pre-bind startup gate rather than declaring a partially checked generation
ready.

## Recovery verification and durable work

The SQLite image preserves complete metadata rows, including historical versions and delete
markers, tags, ACLs, Object Lock retention/legal hold, sealed object and multipart-part data keys,
and multipart reservations, storage generations/intents/path ownership/cleanup records, replication
outbox work, and remote multipart journals. These are database state;
there is no second manifest inventory that can replace them. The per-object files can rebuild the
object index, but they carry no bucket, user, key or policy rows: no manifest can replace
control-plane state. Restoring the database does not restore
the external master-key ring or recreate the outcome of an ambiguous remote request.

Restore prepares fresh ownership before database publication; startup commits another fresh
storage generation under the node lock. Both resolve prior intents
only after kernel quiescence checks, release interrupted multipart completion and replication
ownership through the canonical Writer, and run full reconciliation. Intents, cleanup claims,
live rows, and failed rebuild metadata paths protect their exact paths during the scan; cleanup
retirement still requires durable namespace absence. Snapshot generation and cleanup leases are never reused as serving ownership. Coverage
is invalidated by restore and full scans are mandatory. A held baseline remains held until an
explicit baseline run completes. A restored active upload must retain its staged
parts and captured tags/lock/encryption intent so the client can retry Complete. Replication work may
be attempted again: generic S3 destinations can gain another version after an ambiguous prior
success. Isolate an old primary before resuming a restored node to avoid two independent sources
replaying the same backlog.

The live `conformance/backup_restore.sh` gate includes `recovery_state.py`, which writes this state
through the S3 API, interrupts a real replication request, checks every table's complete rows across
snapshot/restore, verifies versioned reads and protection, and completes a restored encrypted upload.
It also rejects backup under a live node lock, sharded topology, a snapshot missing an authoritative
part, and startup with the wrong master key. The failpoints `crash_multipoint.sh` gate additionally
pauses Complete after durable assembly, kills the process with an exact completion claim persisted,
and verifies that restoration/restart makes the upload retryable without leaking the assembled blob;
its `blob_after_assemble` arm also asserts the surviving durable pair is a data file plus a v2
sidecar carrying that assembly's exact part layout. These checks are distinct from the
database-publication unit tests that pin the old/new generations on either side of the atomic rename.

The shell gate also exercises a completed **three-part multipart object** end to end: two 5 MiB parts
and a smaller final part, with `GET ?partNumber=1/2/3` recording each part's bytes, `Content-Range`,
`x-amz-mp-parts-count` and the composite ETag before the snapshot. It asserts `blobs/` pairs the
object's v2 `<uuid>.meta` (`format_version` 2, exact part numbers/sizes, same ETag and logical size)
with its data file, then restores into a fresh data directory and requires the sidecar to be
byte-identical and the three part reads to concatenate to the original object. A final arm rewrites
one restored sidecar as a layout-less v1 record and removes its index row (a simulated lost WAL
tail): startup rebuild must re-create the row **without** parts, and `?partNumber=1` must fail closed
with `400 InvalidPart` while a plain `GET` still returns the full object. Limits: this covers
snapshot fidelity and the rebuild path, not payload integrity (that is `cairn integrity`), not a
whole-database deletion (a rebuild creates no buckets or users), and not an older binary that cannot
decode a v3 sidecar at all.

Remote multipart journals preserve the exact destination identity and any upload ID received before
the crash. On startup, the Writer invalidates abandoned delivery and cleanup ownership; existing
replication workers reclaim known upload IDs using the saved target route. A missing initiation
receipt is different: the destination may already hold an upload whose ID the source never learned.
That journal row remains an explicit orphan incident and requires destination lifecycle cleanup;
a successful retry of the object does not make that old remote upload disappear. Preserve the
original target configuration until known cleanup debt drains.

The additional `conformance/recovery_remote.py` drill uses a real Cairn destination behind an HTTP
proxy. It holds successful initiation, part, and (with `--cleanup-lease`) abort responses, kills the
source, then compares every durable row across offline backup and restore. It checks unknown-ID
incident retention, known-ID cleanup, startup release of abandoned cleanup ownership, and exact
native version identity after redelivery. This harness requires the schema-v33 streaming sender;
all three fault arms passed against the final v33 sender implementation at `5a9a9b1`.

## Offline baseline and interrupted-baseline recovery

Before upgrading an existing installation to the new storage protocol, stop the old node, take a
backup with its compatible binary, and perform a fresh restore drill in an isolated data directory
with the original keys. Verify object reads and active multipart recovery. Keep that verified
pre-upgrade snapshot as the rollback image; unsupported older writers must never open upgraded
metadata. The baseline command's automatic snapshot is additional protection and does not replace
this operational prerequisite.

With the new binary and the server still stopped, choose a new empty backup directory outside
the data root:

```sh
cairn storage-baseline /backup/cairn-baseline-2026-09-08
```

The command supports one local SQLite database, matching native backup/restore. It holds the same
node lock for snapshot validation, classification, exact cleanup and completion. Before each start
or resume it creates a fresh snapshot and verifies the database and referenced-file presence.
Opening the source may apply migrations, so this snapshot is not necessarily a pre-upgrade rollback
image. These automated checks do not run a restore drill or decrypt every payload.

The baseline first marks coverage incomplete and holds legacy staging charges. It classifies the
entire supported namespace through bounded Writer batches before deleting classified orphan files.
Unknown names, symlinks, descendant mounts, hard links, missing live files and I/O errors block
completion. Only the exact configured database/sidecars and retained node-lock filenames are
exempt infrastructure entries; an arbitrary lock-like filename is not exempt. The detailed proof
and quota-release sequence is in [ARCH 8.5.1](storage-durability.md#851-offline-storage-baseline).

If the operation fails or is interrupted after establishing the hold, ordinary `serve` and
reclaiming maintenance refuse to proceed. Preserve the reported files and snapshot, resolve the
specific unsupported artifact or storage error, then rerun `storage-baseline` with another empty
backup destination. Do not clear the hold or accounting rows manually. Each resume uses a new
generation and baseline identity and repeats classification; an old release proof cannot be reused.

A snapshot of held metadata remains restorable conservatively. Restore publishes a fresh-generation
held image and reports that an explicit baseline is required; it does not release copied charges or
start serving. Run the baseline against that target before starting Cairn. Completed baseline
coverage preserves active encrypted parts, historical versions and Object Lock metadata, but is not
a substitute for payload integrity verification. Full startup scans remain enabled after completion;
the current performance evidence did not qualify journal-only startup.

## Database-path upgrade requirement

`CAIRN_DB_PATH` may be a direct child of `CAIRN_DATA_DIR` (the default) or outside it on the same
filesystem. It may **not** be in a deeper directory below the data root. Reconciliation treats
every top-level data-root directory other than `.staging` as a bucket, so a former layout such as
`CAIRN_DATA_DIR=/srv/cairn` with `CAIRN_DB_PATH=/srv/cairn/meta/cairn.db` is unsafe and is now
rejected by `validate-config` and every node-local command.

Before upgrading such a node, stop Cairn and every SQLite tool. Confirm the old binary completed a
non-busy truncating checkpoint and that `cairn.db-wal`, `cairn.db-shm`, and `cairn.db-journal` are
absent; do not move only the main file while a sidecar exists. Move the self-contained database to
`/srv/cairn/cairn.db` (or another path on the same filesystem), remove the now-empty `meta/`
directory so it cannot be interpreted as a bucket, update `CAIRN_DB_PATH`, run
`cairn validate-config`, and retain an out-of-band copy until `cairn integrity` succeeds.

Do not use this format to migrate between metadata engines or shard counts. Export/import through
the S3 surface is the supported cross-topology path.
