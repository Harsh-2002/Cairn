import { saveDownload } from "@/lib/download";
import { useEndpoints } from "@/lib/use-endpoints";
import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type ChangeEvent,
  type DragEvent,
  type FormEvent,
} from "react";
import { useParams } from "react-router";
import {
  Check,
  ChevronDown,
  CircleAlert,
  FileBox,
  Folder,
  FolderPlus,
  FolderUp,
  Loader2,
  MoreHorizontal,
  Search,
  ShieldCheck,
  Tag,
  Trash2,
  Upload,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/primitives/badge";
import { Button } from "@/components/primitives/button";
import { Checkbox } from "@/components/primitives/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/primitives/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/primitives/dropdown-menu";
import { Input } from "@/components/primitives/input";
import { Label } from "@/components/primitives/label";
import { Progress } from "@/components/primitives/progress";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectTrigger,
  SelectValue,
} from "@/components/primitives/select";
import { TableCell, TableRow } from "@/components/primitives/table";
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@/components/primitives/breadcrumb";
import { ConfirmDialog } from "@/components/confirm-dialog";
import { ObjectPreview, type PreviewItem } from "@/components/object-preview";
import { DataTable, SkeletonRows, type Column } from "@/components/data-table";
import { FieldError } from "@/components/field-error";
import { EmptyState } from "@/components/empty-state";
import { ErrorAlert } from "@/components/error-alert";
import { ObjectTagsDialog } from "@/components/object-tags-dialog";
import { RefreshButton } from "@/components/refresh-button";
import { ManageSharesDialog } from "@/components/manage-shares-dialog";
import { ShareDialog } from "@/components/share-dialog";
import { StatusBadge } from "@/components/status-badge";
import { api, errorMessage } from "@/lib/api";
import { bytes, speed, whenMs } from "@/lib/format";
import {
  bulkDelete,
  copyObject,
  createFolder,
  deleteObject,
  getObjectDownload,
  getObjectLockConfig,
  listObjectVersions,
  putObjectWithProgress,
  type ObjectVersion,
} from "@/lib/s3";
import { ObjectLockDialog } from "@/components/object-lock-dialog";
import type {
  ObjectEntry,
  TagObjectItem,
  TagSummaryItem,
} from "@/lib/types";
import { cn } from "@/lib/utils";

interface UploadItem {
  name: string;
  status: "uploading" | "done" | "failed";
  loaded: number;
  total: number;
  bytesPerSec: number;
  message?: string;
}

// A file plus its target key suffix under the current folder (preserves nested
// structure for folder uploads: "myfolder/sub/file.txt").
interface PendingUpload {
  file: File;
  rel: string;
}

const UPLOAD_STATUS_WORD: Record<UploadItem["status"], string> = {
  uploading: "uploading",
  done: "uploaded",
  failed: "failed",
};

// Column definitions for the three listing tables (folder/object listing, version
// listing, tag-filtered listing). All share the same Size/Modified/Actions shape;
// only the first column's label differs.
const OBJECT_COLUMNS: Column[] = [
  { key: "name", label: "Name" },
  { key: "size", label: "Size", className: "text-right" },
  { key: "modified", label: "Modified" },
  { key: "actions", label: "Actions", srOnly: true },
];

const TAG_COLUMNS: Column[] = [
  { key: "object", label: "Object" },
  { key: "size", label: "Size", className: "text-right" },
  { key: "modified", label: "Modified" },
  { key: "actions", label: "Actions", srOnly: true },
];

// One skeleton width per column, written as literal Tailwind classes for the JIT.
const LISTING_SKELETON_WIDTHS = ["w-64", "w-16", "w-36", "w-8"];

export function BucketBrowser() {
  // :name comes from the parent /buckets/:name layout route. Keying the page by the bucket
  // resets every listing, upload and dialog state when navigation changes the bucket.
  const { name = "" } = useParams<{ name: string }>();
  return <BucketBrowserPage key={name} name={name} />;
}

function BucketBrowserPage({ name }: { name: string }) {
  const { apiIssue } = useEndpoints();

  const filterId = useId();

  // ---- listing -----------------------------------------------------------------
  // `path` is the current folder ("" at the root, always "/"-terminated below);
  // `filter` narrows within it. The effective listing prefix is path + filter,
  // always folded at "/" so key groups render as folders.
  const [path, setPath] = useState("");
  const [filterInput, setFilterInput] = useState("");
  const [filter, setFilter] = useState("");
  const [objects, setObjects] = useState<ObjectEntry[] | null>(null);
  const [versions, setVersions] = useState<ObjectVersion[]>([]);
  const [showVersions, setShowVersions] = useState(false);
  const [folders, setFolders] = useState<string[]>([]);
  const [next, setNext] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // ---- tag filter --------------------------------------------------------------
  // When set, the browser switches from the folder listing to a flat list of the
  // objects carrying this exact tag (cross-prefix). `bucketTags` lazy-loads the
  // tags in use in this bucket for the toolbar control; null means "not loaded".
  const [tagFilter, setTagFilter] = useState<{ key: string; value: string } | null>(
    null,
  );
  const [bucketTags, setBucketTags] = useState<TagSummaryItem[] | null>(null);
  const [tagsLoading, setTagsLoading] = useState(false);
  const [tagObjects, setTagObjects] = useState<TagObjectItem[] | null>(null);
  const [tagBusy, setTagBusy] = useState(false);
  const [tagError, setTagError] = useState<string | null>(null);

  // Stale-response guard: any new load (or a bucket/path change) bumps the
  // ticket so an older in-flight response can't clobber newer state.
  const seqRef = useRef(0);
  // A keyed bucket page unmounts on navigation; old upload/load closures must not
  // issue a late refresh for the previous bucket.
  const mountedRef = useRef(true);
  useEffect(
    () => () => {
      mountedRef.current = false;
      seqRef.current += 1;
    },
    [],
  );

  // Switching buckets resets the whole browser.
  useEffect(() => {
    setPath("");
    setFilterInput("");
    setFilter("");
    setObjects(null);
    setVersions([]);
    setShowVersions(false);
    setFolders([]);
    setNext(null);
    setError(null);
    setUploads([]);
    setTagFilter(null);
    setBucketTags(null);
    setTagObjects(null);
    setTagError(null);
  }, [name]);

  // Debounce the filter; changing it resets paging via load().
  useEffect(() => {
    const t = setTimeout(() => setFilter(filterInput), 300);
    return () => clearTimeout(t);
  }, [filterInput]);

  const listPrefix = path + filter;

  const load = useCallback(async () => {
    const ticket = ++seqRef.current;
    setError(null);
    setRefreshing(true);
    try {
      if (showVersions) {
        // Version mode lists every version + delete marker (no server paging here).
        const res = await listObjectVersions(name, listPrefix, "/");
        if (ticket !== seqRef.current) return;
        setVersions(res.versions);
        setFolders(res.commonPrefixes);
        setObjects([]); // mark "loaded" so the skeleton clears
        setNext(null);
      } else {
        const res = await api.listObjects(name, {
          prefix: listPrefix,
          delimiter: "/",
          limit: 100,
        });
        if (ticket !== seqRef.current) return;
        setObjects(res.objects ?? []);
        setVersions([]);
        setFolders(res.common_prefixes ?? []);
        setNext(res.next ?? null);
      }
    } catch (e) {
      if (ticket !== seqRef.current) return;
      setError(errorMessage(e, "Failed to load objects."));
    } finally {
      if (ticket === seqRef.current) setRefreshing(false);
    }
  }, [name, listPrefix, showVersions]);

  useEffect(() => {
    // Tag-filter mode owns the listing; the folder load() pauses while it's active.
    if (tagFilter) return;
    void load();
  }, [load, tagFilter]);

  // Lazy-load the bucket's in-use tags for the "Filter by tag" control. Runs on
  // first open (or when the bucket changes via the reset above).
  const loadBucketTags = useCallback(async () => {
    if (tagsLoading) return;
    setTagsLoading(true);
    try {
      const res = await api.listTags(name);
      setBucketTags(res.tags ?? []);
    } catch (e) {
      setBucketTags([]);
      toast.error(errorMessage(e, "Failed to load tags."));
    } finally {
      setTagsLoading(false);
    }
  }, [name, tagsLoading]);

  // Tag-filter listing: fetch the flat set of objects carrying the chosen tag.
  useEffect(() => {
    if (!tagFilter) {
      setTagObjects(null);
      setTagError(null);
      return;
    }
    let cancelled = false;
    setTagBusy(true);
    setTagError(null);
    setTagObjects(null);
    api
      .listTagObjects(tagFilter.key, tagFilter.value, name)
      .then((res) => {
        if (cancelled) return;
        setTagObjects(res.objects ?? []);
      })
      .catch((e) => {
        if (cancelled) return;
        setTagError(errorMessage(e, "Failed to load tagged objects."));
      })
      .finally(() => {
        if (!cancelled) setTagBusy(false);
      });
    return () => {
      cancelled = true;
    };
  }, [tagFilter, name]);

  // Selection is scoped to the current folder/mode; clear it on any navigation.
  useEffect(() => {
    setSelected(new Set());
  }, [name, listPrefix, showVersions]);

  async function loadMore() {
    if (!next || loadingMore) return;
    const ticket = seqRef.current;
    setLoadingMore(true);
    setError(null);
    try {
      const res = await api.listObjects(name, {
        prefix: listPrefix,
        delimiter: "/",
        limit: 100,
        cursor: next,
      });
      if (ticket !== seqRef.current) return;
      setObjects((cur) => [...(cur ?? []), ...(res.objects ?? [])]);
      setFolders((cur) => [...new Set([...cur, ...(res.common_prefixes ?? [])])]);
      setNext(res.next ?? null);
    } catch (e) {
      if (ticket === seqRef.current)
        setError(errorMessage(e, "Failed to load more objects."));
    } finally {
      setLoadingMore(false);
    }
  }

  function enterFolder(prefix: string) {
    setPath(prefix);
    setFilterInput("");
    setFilter("");
  }

  // Breadcrumb segments for the current path ("docs/sub/" → ["docs", "sub"]).
  const segments = path.split("/").filter(Boolean);

  // ---- uploads -------------------------------------------------------------------
  const fileInputRef = useRef<HTMLInputElement>(null);
  const folderInputRef = useRef<HTMLInputElement>(null);
  const [uploads, setUploads] = useState<UploadItem[]>([]);
  const [uploading, setUploading] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  // Counter-based drag tracking: child enter/leave events would flicker a boolean.
  const dragDepth = useRef(0);

  const uploadAll = useCallback(
    async (items: PendingUpload[]) => {
      if (!mountedRef.current || items.length === 0 || uploading) return;
      if (apiIssue) { toast.error(apiIssue.message); return; }
      setUploading(true);
      setUploads(
        items.map((it) => ({
          name: path + it.rel,
          status: "uploading" as const,
          loaded: 0,
          total: it.file.size,
          bytesPerSec: 0,
        })),
      );
      let okCount = 0;
      for (const [i, it] of items.entries()) {
        try {
          // Uploads land under the folder being viewed, preserving any nested
          // path from a folder pick. Encryption is the bucket's default-SSE
          // setting — no per-upload choice.
          await putObjectWithProgress(name, path + it.rel, it.file, (p) => {
            setUploads((u) =>
              u.map((x, j) =>
                j === i
                  ? { ...x, loaded: p.loaded, total: p.total, bytesPerSec: p.bytesPerSec }
                  : x,
              ),
            );
          });
          okCount++;
          setUploads((u) =>
            u.map((x, j) =>
              j === i
                ? { ...x, status: "done" as const, loaded: x.total, bytesPerSec: 0 }
                : x,
            ),
          );
        } catch (err) {
          setUploads((u) =>
            u.map((x, j) =>
              j === i
                ? {
                    ...x,
                    status: "failed" as const,
                    bytesPerSec: 0,
                    message: errorMessage(err, "Upload failed."),
                  }
                : x,
            ),
          );
        }
      }
      if (!mountedRef.current) return;
      setUploading(false);
      if (okCount > 0) {
        toast.success(`${okCount} file${okCount === 1 ? "" : "s"} uploaded`);
        void load();
      } else {
        toast.error("Upload failed.");
      }
    },
    [name, path, uploading, load, apiIssue],
  );

  // Map picked Files to uploads, honoring webkitRelativePath (set by a folder pick).
  function toPending(files: File[]): PendingUpload[] {
    return files.map((f) => ({
      file: f,
      rel: (f as File & { webkitRelativePath?: string }).webkitRelativePath || f.name,
    }));
  }

  function onFilesPicked(e: ChangeEvent<HTMLInputElement>) {
    const files = Array.from(e.target.files ?? []);
    e.target.value = ""; // allow re-picking the same file later
    void uploadAll(toPending(files));
  }

  // Walk a dropped folder tree (webkitGetAsEntry) into a flat list with relative
  // paths, so dropping a folder uploads its whole contents. Entries must be read
  // synchronously during the drop event, before any await.
  async function gatherDropped(dt: DataTransfer): Promise<PendingUpload[]> {
    const entries = Array.from(dt.items ?? [])
      .map((it) => (it.webkitGetAsEntry ? it.webkitGetAsEntry() : null))
      .filter((e): e is FileSystemEntry => e !== null);
    if (entries.length === 0) return toPending(Array.from(dt.files ?? []));

    const out: PendingUpload[] = [];
    const walk = async (entry: FileSystemEntry, prefix: string): Promise<void> => {
      if (entry.isFile) {
        const file = await new Promise<File>((res, rej) =>
          (entry as FileSystemFileEntry).file(res, rej),
        );
        out.push({ file, rel: prefix + entry.name });
      } else if (entry.isDirectory) {
        const reader = (entry as FileSystemDirectoryEntry).createReader();
        // readEntries returns one batch at a time; loop until it returns none.
        for (;;) {
          const batch = await new Promise<FileSystemEntry[]>((res, rej) =>
            reader.readEntries(res, rej),
          );
          if (batch.length === 0) break;
          for (const child of batch) await walk(child, `${prefix}${entry.name}/`);
        }
      }
    };
    for (const e of entries) await walk(e, "");
    return out;
  }

  function onDrop(e: DragEvent) {
    e.preventDefault();
    dragDepth.current = 0;
    setDragOver(false);
    void gatherDropped(e.dataTransfer).then((items) => uploadAll(items));
  }

  // ---- per-object actions ----------------------------------------------------------
  const [shareKey, setShareKey] = useState<string | null>(null);
  const [manageSharesKey, setManageSharesKey] = useState<string | null>(null);
  const [tagsKey, setTagsKey] = useState<string | null>(null);
  const [lockKey, setLockKey] = useState<string | null>(null);
  // Whether this bucket has Object Lock enabled, fetched once so the per-object lock action only
  // appears where it works (the ?retention / ?legal-hold endpoints error on non-lock buckets).
  const [lockEnabled, setLockEnabled] = useState(false);
  useEffect(() => {
    let live = true;
    getObjectLockConfig(name)
      .then((c) => live && setLockEnabled(c.enabled))
      .catch(() => live && setLockEnabled(false));
    return () => {
      live = false;
    };
  }, [name]);
  const [pendingDelete, setPendingDelete] = useState<{
    bucket: string;
    key: string;
  } | null>(null);
  const [deleting, setDeleting] = useState(false);

  // Inline object preview (image / video / audio / pdf / text / …), opened from an object name or the
  // row "Preview" action. `preview` snapshots the previewable set + the current index so the viewer
  // can page prev/next; the viewer renders every path through a script-inert mechanism (audit #13).
  const [preview, setPreview] = useState<{ items: PreviewItem[]; index: number } | null>(null);
  const objectPreviewItems = useMemo<PreviewItem[]>(
    () => (objects ?? []).map((o) => ({ key: o.key, size: o.size })),
    [objects],
  );
  const tagPreviewItems = useMemo<PreviewItem[]>(
    () =>
      (tagObjects ?? []).map((o) => ({
        key: o.key,
        size: o.size,
        versionId: o.version_id && o.version_id !== "null" ? o.version_id : undefined,
      })),
    [tagObjects],
  );
  const openPreviewAt = useCallback((items: PreviewItem[], key: string) => {
    const index = items.findIndex((it) => it.key === key);
    setPreview({ items, index: index < 0 ? 0 : index });
  }, []);

  // Multi-select for bulk delete (object mode only).
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [bulkDeleting, setBulkDeleting] = useState(false);
  const [bulkDownloading, setBulkDownloading] = useState(false);
  const [confirmBulk, setConfirmBulk] = useState<{ bucket: string } | null>(null);

  // Recursive folder (prefix) delete: removes every object + version under a prefix.
  const [pendingFolderDelete, setPendingFolderDelete] = useState<{
    bucket: string;
    prefix: string;
  } | null>(null);
  const [deletingFolder, setDeletingFolder] = useState(false);

  async function confirmFolderDelete() {
    const target = pendingFolderDelete;
    if (!target || deletingFolder) return;
    const { bucket, prefix } = target;
    setDeletingFolder(true);
    try {
      let total = 0;
      // A protected version can be returned again on a later partial pass. Count failures by the
      // server's stable (key, version-id) identity so the toast never inflates one WORM row into
      // several failures.
      const failedVersions = new Set<string>();
      // The endpoint deletes in batches; loop while `more` is true, capped to
      // avoid an unbounded loop if the server keeps reporting more.
      for (let i = 0; i < 50; i++) {
        const r = await api.deletePrefix(bucket, prefix);
        total += r.deleted;
        for (const error of r.errors) {
          failedVersions.add(`${error.key}\u0000${error.version_id}`);
        }
        // A protected version is stable until its retention/hold changes. Avoid immediately
        // retrying the same partial result 50 times when this pass made no forward progress.
        if (!r.more || r.deleted === 0) break;
      }
      const errorCount = failedVersions.size;
      if (errorCount > 0) {
        toast.error(
          `Deleted ${total} object${total === 1 ? "" : "s"}, ${errorCount} failed.`,
        );
      } else {
        toast.success(`Deleted ${total} object${total === 1 ? "" : "s"}`);
      }
      if (!mountedRef.current) return;
      setPendingFolderDelete(null);
      if (bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Failed to delete folder."));
    } finally {
      setDeletingFolder(false);
    }
  }

  function toggleSelected(key: string) {
    setSelected((cur) => {
      const next = new Set(cur);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  }

  async function confirmBulkDelete() {
    const target = confirmBulk;
    if (!target || selected.size === 0) return;
    setBulkDeleting(true);
    try {
      const r = await bulkDelete(target.bucket, [...selected]);
      if (r.errors.length > 0) {
        toast.error(`Deleted ${r.deleted}, ${r.errors.length} failed.`);
      } else {
        toast.success(
          `Deleted ${r.deleted} object${r.deleted === 1 ? "" : "s"}.`,
        );
      }
      if (!mountedRef.current) return;
      setSelected(new Set());
      setConfirmBulk(null);
      if (target.bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Bulk delete failed."));
    } finally {
      setBulkDeleting(false);
    }
  }

  // Copy / move (rename) one object via server-side CopyObject.
  const [copySource, setCopySource] = useState<{
    bucket: string;
    key: string;
  } | null>(null);
  const [copyDest, setCopyDest] = useState("");
  const [copyAsMove, setCopyAsMove] = useState(false);
  const [copying, setCopying] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);

  async function submitCopy(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const source = copySource;
    const dest = copyDest.trim();
    if (!source || !dest) {
      setCopyError("Enter a destination key.");
      return;
    }
    if (dest === source.key) {
      setCopyError("Choose a different destination key.");
      return;
    }
    setCopyError(null);
    setCopying(true);
    try {
      await copyObject(source.bucket, source.key, dest);
      if (copyAsMove) await deleteObject(source.bucket, source.key);
      toast.success(copyAsMove ? "Object moved." : "Object copied.");
      if (!mountedRef.current) return;
      setCopySource(null);
      if (source.bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Copy failed."));
    } finally {
      setCopying(false);
    }
  }

  // Create-folder dialog (a zero-byte "prefix/" marker in the current folder).
  const [folderTarget, setFolderTarget] = useState<{
    bucket: string;
    prefix: string;
  } | null>(null);
  const [folderName, setFolderName] = useState("");
  const [creatingFolder, setCreatingFolder] = useState(false);
  const [folderError, setFolderError] = useState<string | null>(null);

  async function submitCreateFolder(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const target = folderTarget;
    if (!target) return;
    const seg = folderName.trim().replace(/\/+$/, "");
    if (!seg) {
      setFolderError("Enter a folder name.");
      return;
    }
    if (seg.includes("/")) {
      setFolderError("Folder names can't contain “/”.");
      return;
    }
    setFolderError(null);
    setCreatingFolder(true);
    try {
      await createFolder(target.bucket, target.prefix + seg);
      toast.success(`Folder “${seg}” created`);
      if (!mountedRef.current) return;
      setFolderTarget(null);
      setFolderName("");
      if (target.bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Failed to create the folder."));
    } finally {
      setCreatingFolder(false);
    }
  }

  async function download(key: string, versionId?: string) {
    try {
      saveDownload(await getObjectDownload(name, key, versionId));
    } catch (e) {
      toast.error(errorMessage(e, "Download failed."));
    }
  }

  // Download every selected object. Each fetch→anchor click is spaced by the awaited blob fetch, so
  // the browser handles them as a sequence rather than one burst; a per-object failure is counted,
  // not fatal, and the summary toast reports the split.
  async function downloadSelected() {
    if (selected.size === 0) return;
    setBulkDownloading(true);
    const keys = [...selected];
    let ok = 0;
    try {
      for (const key of keys) {
        try {
          saveDownload(await getObjectDownload(name, key));
          ok++;
        } catch {
          /* counted in the summary below */
        }
      }
      if (ok === keys.length) {
        toast.success(`Downloaded ${ok} object${ok === 1 ? "" : "s"}.`);
      } else {
        toast.error(
          `Downloaded ${ok} of ${keys.length}; ${keys.length - ok} failed.`,
        );
      }
    } finally {
      setBulkDownloading(false);
    }
  }

  // Permanently deleting a specific version (versioned buckets only).
  const [pendingVersionDelete, setPendingVersionDelete] = useState<{
    bucket: string;
    version: ObjectVersion;
  } | null>(null);
  const [deletingVersion, setDeletingVersion] = useState(false);

  async function confirmVersionDelete() {
    const target = pendingVersionDelete;
    if (!target || deletingVersion) return;
    const { bucket, version: v } = target;
    setDeletingVersion(true);
    try {
      await deleteObject(bucket, v.key, v.versionId);
      toast.success("Version permanently deleted.");
      if (!mountedRef.current) return;
      setPendingVersionDelete(null);
      if (bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Delete failed."));
    } finally {
      setDeletingVersion(false);
    }
  }

  async function confirmDelete() {
    const target = pendingDelete;
    if (!target || deleting) return;
    setDeleting(true);
    try {
      await deleteObject(target.bucket, target.key);
      toast.success("Object deleted.");
      if (!mountedRef.current) return;
      setPendingDelete(null);
      if (target.bucket === name) void load();
    } catch (e) {
      toast.error(errorMessage(e, "Delete failed."));
    } finally {
      setDeleting(false);
    }
  }

  const showSkeleton = objects === null && !error;
  const itemCount = showVersions ? versions.length : (objects?.length ?? 0);
  const showEmpty = objects !== null && itemCount === 0 && folders.length === 0;

  // Upload batch aggregates (overall % + combined live speed).
  const uploadDone = uploads.filter((u) => u.status === "done").length;
  const uploadTotalBytes = uploads.reduce((s, u) => s + u.total, 0);
  const uploadLoadedBytes = uploads.reduce(
    (s, u) => s + (u.status === "done" ? u.total : u.loaded),
    0,
  );
  const uploadOverallPct =
    uploadTotalBytes > 0
      ? Math.floor((uploadLoadedBytes / uploadTotalBytes) * 100)
      : 0;
  const uploadAggSpeed = uploads
    .filter((u) => u.status === "uploading")
    .reduce((s, u) => s + u.bytesPerSec, 0);

  return (
    <div
      className="space-y-4"
      onDragEnter={(e) => {
        if (!e.dataTransfer.types.includes("Files")) return;
        e.preventDefault();
        dragDepth.current++;
        setDragOver(true);
      }}
      onDragOver={(e) => {
        if (e.dataTransfer.types.includes("Files")) e.preventDefault();
      }}
      onDragLeave={() => {
        dragDepth.current = Math.max(0, dragDepth.current - 1);
        if (dragDepth.current === 0) setDragOver(false);
      }}
      onDrop={onDrop}
    >
      {/* Toolbar: filter + refresh on the left, upload on the right. */}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-3">
        <div className="relative w-full sm:w-auto">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground"
          />
          <label className="sr-only" htmlFor={filterId}>
            Filter this folder by name prefix
          </label>
          <Input
            id={filterId}
            value={filterInput}
            placeholder="Filter this folder"
            autoComplete="off"
            spellCheck={false}
            className="w-full pl-8 font-mono text-[13px] sm:w-56"
            onChange={(e) => setFilterInput(e.target.value)}
          />
        </div>
        <div className="flex w-full items-center gap-3 sm:w-auto">
          <RefreshButton
            loading={objects === null}
            refreshing={refreshing}
            onClick={() => void load()}
          />
          <Button
            type="button"
            variant={showVersions ? "secondary" : "outline"}
            aria-pressed={showVersions}
            disabled={tagFilter !== null}
            onClick={() => {
              setObjects(null);
              setShowVersions((v) => !v);
            }}
          >
            {showVersions ? "Hide versions" : "Show versions"}
          </Button>
        </div>

        {/* Filter by tag: switches the listing to a flat, cross-prefix view of the
            objects carrying the chosen tag. Tags lazy-load on first open. */}
        <Select
          value={
            tagFilter ? JSON.stringify([tagFilter.key, tagFilter.value]) : "__all__"
          }
          onOpenChange={(open) => {
            if (open && bucketTags === null) void loadBucketTags();
          }}
          onValueChange={(v) => {
            if (v === "__all__") {
              setTagFilter(null);
              return;
            }
            const tag = (bucketTags ?? []).find(
              (t) => JSON.stringify([t.tag_key, t.tag_value]) === v,
            );
            if (tag) {
              if (showVersions) setShowVersions(false);
              setTagFilter({ key: tag.tag_key, value: tag.tag_value });
            }
          }}
        >
          <SelectTrigger
            className={cn("w-full sm:w-[180px]", tagFilter && "border-ring")}
            aria-label="Filter by tag"
          >
            <Tag aria-hidden="true" className="size-4 text-muted-foreground" />
            <SelectValue placeholder="Filter by tag" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="__all__">All objects</SelectItem>
            {tagsLoading ? (
              <div className="px-2 py-1.5 text-[13px] text-muted-foreground">
                Loading tags…
              </div>
            ) : (bucketTags?.length ?? 0) === 0 ? (
              <div className="px-2 py-1.5 text-[13px] text-muted-foreground">
                No tags in this bucket
              </div>
            ) : (
              <SelectGroup>
                <SelectLabel>Tags in use</SelectLabel>
                {bucketTags?.map((t) => (
                  <SelectItem
                    key={JSON.stringify([t.tag_key, t.tag_value])}
                    value={JSON.stringify([t.tag_key, t.tag_value])}
                  >
                    <span className="font-mono text-[13px]">
                      {t.tag_key}={t.tag_value}
                    </span>{" "}
                    <span className="text-muted-foreground">({t.object_count})</span>
                  </SelectItem>
                ))}
              </SelectGroup>
            )}
          </SelectContent>
        </Select>

        <div className="ms-auto flex w-full items-center gap-3 sm:w-auto">
          <p
            className={cn(
              "hidden text-[13px] sm:block",
              dragOver ? "font-medium text-foreground" : "text-muted-foreground",
            )}
          >
            {dragOver ? "Drop files to upload" : "or drag files anywhere here"}
          </p>
          <input
            ref={fileInputRef}
            type="file"
            multiple
            className="hidden"
            tabIndex={-1}
            aria-hidden="true"
            onChange={onFilesPicked}
          />
          {/* webkitdirectory turns this into a folder picker; it isn't a typed
              React prop, so set it on the DOM node via the ref callback. */}
          <input
            ref={(el) => {
              folderInputRef.current = el;
              if (el) {
                el.setAttribute("webkitdirectory", "");
                el.setAttribute("directory", "");
              }
            }}
            type="file"
            multiple
            className="hidden"
            tabIndex={-1}
            aria-hidden="true"
            onChange={onFilesPicked}
          />
          {/* All add/upload affordances collapse into one Upload menu so the
              toolbar reflows cleanly on narrow viewports. */}
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button" className="w-full sm:w-auto">
                <Upload aria-hidden="true" />
                {uploading ? "Uploading…" : "Upload"}
                <ChevronDown aria-hidden="true" className="ms-auto sm:ms-0" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem
                disabled={uploading || !!apiIssue}
                onSelect={() => fileInputRef.current?.click()}
              >
                <Upload aria-hidden="true" />
                Upload files
              </DropdownMenuItem>
              <DropdownMenuItem
                disabled={uploading || !!apiIssue}
                onSelect={() => folderInputRef.current?.click()}
              >
                <FolderUp aria-hidden="true" />
                Upload folder
              </DropdownMenuItem>
              <DropdownMenuSeparator />
              <DropdownMenuItem
                onSelect={() => {
                  setFolderName("");
                  setFolderError(null);
                  setFolderTarget({ bucket: name, prefix: path });
                }}
              >
                <FolderPlus aria-hidden="true" />
                New folder
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </div>

      {/* Folder breadcrumb: the bucket root plus each path segment. Hidden while a
          tag filter is active, since tag results span every prefix. */}
      {tagFilter ? null : (
      <Breadcrumb aria-label="Object path">
        <BreadcrumbList className="text-[13px]">
          <BreadcrumbItem>
            {path === "" ? (
              <BreadcrumbPage className="font-mono">{name}</BreadcrumbPage>
            ) : (
              <BreadcrumbLink asChild>
                <button
                  type="button"
                  onClick={() => enterFolder("")}
                  className="font-mono"
                >
                  {name}
                </button>
              </BreadcrumbLink>
            )}
          </BreadcrumbItem>
          {segments.map((seg, i) => {
            const target = `${segments.slice(0, i + 1).join("/")}/`;
            const isLast = i === segments.length - 1;
            return (
              <BreadcrumbItem key={target}>
                <BreadcrumbSeparator />
                {isLast ? (
                  <BreadcrumbPage className="font-mono">{seg}</BreadcrumbPage>
                ) : (
                  <BreadcrumbLink asChild>
                    <button
                      type="button"
                      onClick={() => enterFolder(target)}
                      className="font-mono"
                    >
                      {seg}
                    </button>
                  </BreadcrumbLink>
                )}
              </BreadcrumbItem>
            );
          })}
        </BreadcrumbList>
      </Breadcrumb>
      )}

      {/* Per-file upload progress (live %, speed) for the current batch. */}
      {uploads.length > 0 ? (
        <div className="rounded-lg border p-3">
          <div className="mb-2 flex items-center justify-between gap-2">
            <p className="text-xs font-medium text-muted-foreground">
              Uploads — {uploadDone}/{uploads.length}
              {uploading
                ? ` · ${uploadOverallPct}% · ${speed(uploadAggSpeed)}`
                : ""}
            </p>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              disabled={uploading || !!apiIssue}
              onClick={() => setUploads([])}
            >
              Clear
            </Button>
          </div>
          <ul aria-live="polite" className="space-y-2">
            {uploads.map((u, i) => {
              const pct =
                u.total > 0
                  ? Math.floor((u.loaded / u.total) * 100)
                  : u.status === "done"
                    ? 100
                    : 0;
              return (
                <li key={i} className="space-y-1 text-[13px]">
                  <div className="flex items-center gap-2">
                    {u.status === "uploading" ? (
                      <Loader2
                        aria-hidden="true"
                        className="size-4 shrink-0 animate-spin text-muted-foreground"
                      />
                    ) : u.status === "done" ? (
                      <Check
                        aria-hidden="true"
                        className="size-4 shrink-0 text-success"
                      />
                    ) : (
                      <CircleAlert
                        aria-hidden="true"
                        className="size-4 shrink-0 text-destructive"
                      />
                    )}
                    <span
                      className="min-w-0 flex-1 truncate font-mono"
                      title={u.name}
                    >
                      {u.name}
                    </span>
                    <span className="sr-only">
                      {UPLOAD_STATUS_WORD[u.status]}
                    </span>
                    {u.status === "uploading" ? (
                      <span className="shrink-0 tabular-nums text-muted-foreground">
                        {pct}% · {speed(u.bytesPerSec)}
                      </span>
                    ) : u.status === "done" ? (
                      <span className="shrink-0 tabular-nums text-muted-foreground">
                        {bytes(u.total)}
                      </span>
                    ) : null}
                  </div>
                  {u.status === "uploading" ? (
                    <Progress value={pct} className="h-1.5" />
                  ) : null}
                  {u.status === "failed" && u.message ? (
                    <p className="text-destructive">{u.message}</p>
                  ) : null}
                </li>
              );
            })}
          </ul>
        </div>
      ) : null}

      {tagFilter ? (
        <>
          {/* Active tag-filter banner with the matched count and a clear affordance. */}
          <div className="flex flex-wrap items-center gap-2 rounded-lg border bg-muted/40 px-3 py-2 text-[13px]">
            <span className="text-muted-foreground">Filtered by tag:</span>
            <Badge variant="secondary" className="font-mono">
              {tagFilter.key}={tagFilter.value}
            </Badge>
            <span className="text-muted-foreground">
              {tagBusy
                ? "loading…"
                : `${tagObjects?.length ?? 0} object${(tagObjects?.length ?? 0) === 1 ? "" : "s"}`}
            </span>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="ms-auto"
              onClick={() => setTagFilter(null)}
            >
              Clear filter
            </Button>
          </div>

          {tagError ? (
            <ErrorAlert
              title="Couldn't load tagged objects"
              message={tagError}
              onRetry={() => setTagFilter({ ...tagFilter })}
            />
          ) : null}

          {tagBusy && tagObjects === null ? (
            <DataTable columns={TAG_COLUMNS} minWidth={640}>
              <SkeletonRows rows={4} widths={LISTING_SKELETON_WIDTHS} />
            </DataTable>
          ) : tagObjects !== null && tagObjects.length === 0 && !tagError ? (
            <EmptyState
              icon={Tag}
              title="No objects with this tag"
              body="No current objects carry this tag. Clear the filter to return to the folder listing."
            />
          ) : tagObjects !== null && tagObjects.length > 0 ? (
            <DataTable columns={TAG_COLUMNS} minWidth={640}>
              {tagObjects.map((o) => (
                <TableRow key={`${o.key}:${o.version_id}`}>
                  <TableCell className="max-w-[28rem]">
                    <button
                      type="button"
                      onClick={() => openPreviewAt(tagPreviewItems, o.key)}
                      className="block max-w-full truncate text-left font-mono text-[13px] hover:underline focus-visible:underline"
                      title={`Preview ${o.key}`}
                    >
                      {o.key}
                    </button>
                  </TableCell>
                  <TableCell data-label="Size" className="text-right text-[13px] tabular-nums">
                    {bytes(o.size)}
                  </TableCell>
                  <TableCell data-label="Modified" className="whitespace-nowrap text-[13px] text-muted-foreground tabular-nums">
                    {whenMs(o.last_modified_ms)}
                  </TableCell>
                  <TableCell className="text-right">
                    <DropdownMenu>
                      <DropdownMenuTrigger asChild>
                        <Button
                          variant="ghost"
                          size="icon"
                          className="size-10 sm:size-9"
                          aria-label={`Actions for ${o.key}`}
                        >
                          <MoreHorizontal aria-hidden="true" />
                        </Button>
                      </DropdownMenuTrigger>
                      <DropdownMenuContent align="end">
                        <DropdownMenuItem
                          onSelect={() => openPreviewAt(tagPreviewItems, o.key)}
                        >
                          Preview
                        </DropdownMenuItem>
                        <DropdownMenuItem onSelect={() => void download(o.key)}>
                          Download
                        </DropdownMenuItem>
                        <DropdownMenuItem onSelect={() => setTagsKey(o.key)}>
                          <Tag aria-hidden="true" />
                          Edit tags
                        </DropdownMenuItem>
                        {lockEnabled ? (
                          <DropdownMenuItem onSelect={() => setLockKey(o.key)}>
                            <ShieldCheck aria-hidden="true" />
                            Object Lock
                          </DropdownMenuItem>
                        ) : null}
                        <DropdownMenuItem onSelect={() => setShareKey(o.key)}>
                          Share
                        </DropdownMenuItem>
                        <DropdownMenuItem
                          onSelect={() => setManageSharesKey(o.key)}
                        >
                          Manage shares
                        </DropdownMenuItem>
                        <DropdownMenuSeparator />
                        <DropdownMenuItem
                          variant="destructive"
                          onSelect={() =>
                            setPendingDelete({ bucket: name, key: o.key })
                          }
                        >
                          Delete
                        </DropdownMenuItem>
                      </DropdownMenuContent>
                    </DropdownMenu>
                  </TableCell>
                </TableRow>
              ))}
            </DataTable>
          ) : null}
        </>
      ) : (
      <>
      {error ? (
        <ErrorAlert
          title="Couldn't load objects"
          message={error}
          onRetry={() => void load()}
        />
      ) : null}

      {showSkeleton ? (
        <DataTable columns={OBJECT_COLUMNS} minWidth={640}>
          <SkeletonRows rows={4} widths={LISTING_SKELETON_WIDTHS} />
        </DataTable>
      ) : showEmpty ? (
        filter ? (
          <EmptyState
            icon={Search}
            title="Nothing matches this filter"
            body="Clear the filter to see everything in this folder."
          />
        ) : (
          <EmptyState
            icon={FileBox}
            title={path ? "This folder is empty" : "No objects yet"}
            body="Upload files with the button above, or drop them anywhere on this page."
          />
        )
      ) : objects !== null ? (
        <>
          {selected.size > 0 ? (
            <div className="mb-3 flex flex-wrap items-center justify-between gap-2 rounded-lg border bg-muted/40 px-3 py-2">
              <span className="text-[13px]">
                {selected.size} selected
              </span>
              <span className="flex gap-2">
                <Button
                  variant="ghost"
                  size="sm"
                  disabled={bulkDownloading || bulkDeleting}
                  onClick={() => setSelected(new Set())}
                >
                  Clear
                </Button>
                <Button
                  variant="outline"
                  size="sm"
                  disabled={bulkDownloading || bulkDeleting}
                  onClick={() => void downloadSelected()}
                >
                  {bulkDownloading ? "Downloading…" : "Download"}
                </Button>
                <Button
                  variant="destructive-outline"
                  size="sm"
                  disabled={bulkDeleting || bulkDownloading}
                  onClick={() => setConfirmBulk({ bucket: name })}
                >
                  Delete selected
                </Button>
              </span>
            </div>
          ) : null}
          <div
            className={cn(
              "rounded-lg transition-colors",
              dragOver && "ring-2 ring-ring bg-muted/60",
            )}
          >
            <DataTable columns={OBJECT_COLUMNS} minWidth={640}>
                {folders.map((f) => (
                  <TableRow key={f}>
                    <TableCell colSpan={3}>
                      <button
                        type="button"
                        onClick={() => enterFolder(f)}
                        className="flex items-center gap-2 font-mono text-[13px] text-foreground hover:underline underline-offset-4"
                      >
                        <Folder
                          aria-hidden="true"
                          className="size-4 shrink-0 text-muted-foreground"
                        />
                        {f.slice(path.length)}
                      </button>
                    </TableCell>
                    <TableCell className="text-right">
                      <DropdownMenu>
                        <DropdownMenuTrigger asChild>
                          <Button
                            variant="ghost"
                            size="icon"
                            className="size-10 sm:size-9"
                            aria-label={`Actions for folder ${f}`}
                          >
                            <MoreHorizontal aria-hidden="true" />
                          </Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuItem
                            variant="destructive"
                            onSelect={() =>
                              setPendingFolderDelete({ bucket: name, prefix: f })
                            }
                          >
                            <Trash2 aria-hidden="true" />
                            Delete folder
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </TableCell>
                  </TableRow>
                ))}
                {!showVersions &&
                  objects.map((o) => (
                    <TableRow
                      key={o.key}
                      data-state={selected.has(o.key) ? "selected" : undefined}
                    >
                      <TableCell className="max-w-[28rem]">
                        <span className="flex items-center gap-2">
                          <Checkbox
                            checked={selected.has(o.key)}
                            onCheckedChange={() => toggleSelected(o.key)}
                            aria-label={`Select ${o.key}`}
                          />
                          <button
                            type="button"
                            onClick={() => openPreviewAt(objectPreviewItems, o.key)}
                            className="block max-w-full truncate text-left font-mono text-[13px] hover:underline focus-visible:underline"
                            title={`Preview ${o.key}`}
                          >
                            {o.key.slice(path.length) || o.key}
                          </button>
                        </span>
                      </TableCell>
                      <TableCell data-label="Size" className="text-right text-[13px] tabular-nums">
                        {bytes(o.size)}
                      </TableCell>
                      <TableCell data-label="Modified" className="whitespace-nowrap text-[13px] text-muted-foreground tabular-nums">
                        {whenMs(o.last_modified_ms)}
                      </TableCell>
                      <TableCell className="text-right">
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <Button
                              variant="ghost"
                              size="icon"
                              className="size-10 sm:size-9"
                              aria-label={`Actions for ${o.key}`}
                            >
                              <MoreHorizontal aria-hidden="true" />
                            </Button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end">
                            <DropdownMenuItem
                              onSelect={() => openPreviewAt(objectPreviewItems, o.key)}
                            >
                              Preview
                            </DropdownMenuItem>
                            <DropdownMenuItem onSelect={() => void download(o.key)}>
                              Download
                            </DropdownMenuItem>
                            <DropdownMenuItem onSelect={() => setTagsKey(o.key)}>
                              <Tag aria-hidden="true" />
                              Edit tags
                            </DropdownMenuItem>
                            {lockEnabled ? (
                              <DropdownMenuItem
                                onSelect={() => setLockKey(o.key)}
                              >
                                <ShieldCheck aria-hidden="true" />
                                Object Lock
                              </DropdownMenuItem>
                            ) : null}
                            <DropdownMenuItem
                              onSelect={() => {
                                setCopySource({ bucket: name, key: o.key });
                                setCopyDest(o.key);
                                setCopyAsMove(false);
                                setCopyError(null);
                              }}
                            >
                              Copy or move…
                            </DropdownMenuItem>
                            <DropdownMenuItem onSelect={() => setShareKey(o.key)}>
                              Share
                            </DropdownMenuItem>
                            <DropdownMenuItem
                              onSelect={() => setManageSharesKey(o.key)}
                            >
                              Manage shares
                            </DropdownMenuItem>
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              variant="destructive"
                              onSelect={() =>
                            setPendingDelete({ bucket: name, key: o.key })
                          }
                            >
                              Delete
                            </DropdownMenuItem>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </TableCell>
                    </TableRow>
                  ))}
                {showVersions &&
                  versions.map((v) => (
                    <TableRow key={`${v.key}:${v.versionId}`}>
                      <TableCell className="max-w-[28rem]">
                        <span
                          className="block truncate font-mono text-[13px]"
                          title={v.key}
                        >
                          {v.key.slice(path.length) || v.key}
                        </span>
                        <span className="flex items-center gap-1.5 pt-1">
                          {v.isLatest ? (
                            <StatusBadge tone="positive">Latest</StatusBadge>
                          ) : null}
                          {v.isDeleteMarker ? (
                            <StatusBadge tone="warning">Delete marker</StatusBadge>
                          ) : null}
                          <span
                            className="truncate font-mono text-[11px] text-muted-foreground"
                            title={v.versionId}
                          >
                            {v.versionId}
                          </span>
                        </span>
                      </TableCell>
                      <TableCell data-label="Size" className="text-right text-[13px] tabular-nums">
                        {v.isDeleteMarker ? "—" : bytes(v.size)}
                      </TableCell>
                      <TableCell data-label="Modified" className="whitespace-nowrap text-[13px] text-muted-foreground tabular-nums">
                        {whenMs(v.lastModifiedMs)}
                      </TableCell>
                      <TableCell className="text-right">
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <Button
                              variant="ghost"
                              size="icon"
                              className="size-10 sm:size-9"
                              aria-label={`Actions for version ${v.versionId} of ${v.key}`}
                            >
                              <MoreHorizontal aria-hidden="true" />
                            </Button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end">
                            {!v.isDeleteMarker ? (
                              <DropdownMenuItem
                                onSelect={() => void download(v.key, v.versionId)}
                              >
                                Download this version
                              </DropdownMenuItem>
                            ) : null}
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              variant="destructive"
                              onSelect={() =>
                                setPendingVersionDelete({ bucket: name, version: v })
                              }
                            >
                              Delete this version
                            </DropdownMenuItem>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </TableCell>
                    </TableRow>
                  ))}
            </DataTable>
          </div>
          {next ? (
            <div className="flex justify-center">
              <Button
                type="button"
                variant="outline"
                disabled={loadingMore}
                aria-busy={loadingMore}
                onClick={() => void loadMore()}
              >
                {loadingMore ? "Loading…" : "Load more"}
              </Button>
            </div>
          ) : null}
        </>
      ) : null}
      </>
      )}

      <ShareDialog
        bucket={name}
        objectKey={shareKey ?? ""}
        open={shareKey !== null}
        onOpenChange={(open) => {
          if (!open) setShareKey(null);
        }}
      />

      {preview && (
        <ObjectPreview
          bucket={name}
          items={preview.items}
          index={preview.index}
          open
          onIndexChange={(i) => setPreview((p) => (p ? { ...p, index: i } : p))}
          onOpenChange={(open) => {
            if (!open) setPreview(null);
          }}
          onDownload={(it) => void download(it.key, it.versionId)}
          onShare={(it) => setShareKey(it.key)}
        />
      )}

      <ManageSharesDialog
        bucket={name}
        objectKey={manageSharesKey ?? ""}
        open={manageSharesKey !== null}
        onOpenChange={(open) => {
          if (!open) setManageSharesKey(null);
        }}
      />

      <ConfirmDialog
        open={pendingDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDelete(null);
        }}
        title="Delete object"
        description={
          <>
            This permanently deletes{" "}
            <span className="break-all font-mono text-[13px] text-foreground">
              {pendingDelete?.bucket}/{pendingDelete?.key}
            </span>
            . This cannot be undone.
          </>
        }
        confirmLabel={deleting ? "Deleting…" : "Delete object"}
        cancelLabel="Keep object"
        destructive
        busy={deleting}
        onConfirm={() => void confirmDelete()}
      />

      <ConfirmDialog
        open={pendingVersionDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingVersionDelete(null);
        }}
        title="Delete this version"
        description={
          <>
            This permanently removes version{" "}
            <span className="break-all font-mono text-[13px] text-foreground">
              {pendingVersionDelete?.version.versionId}
            </span>{" "}
            of{" "}
            <span className="break-all font-mono text-[13px] text-foreground">
              {pendingVersionDelete?.version.key}
            </span>
            . This cannot be undone.
          </>
        }
        confirmLabel={deletingVersion ? "Deleting…" : "Delete version"}
        cancelLabel="Keep version"
        destructive
        busy={deletingVersion}
        onConfirm={() => void confirmVersionDelete()}
      />

      <ConfirmDialog
        open={confirmBulk !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmBulk(null);
        }}
        title="Delete selected objects"
        description={`This permanently deletes ${selected.size} object${selected.size === 1 ? "" : "s"} from ${confirmBulk?.bucket ?? name}. This cannot be undone.`}
        confirmLabel={bulkDeleting ? "Deleting…" : "Delete selected"}
        cancelLabel="Keep objects"
        destructive
        busy={bulkDeleting}
        onConfirm={() => void confirmBulkDelete()}
      />

      <ConfirmDialog
        open={pendingFolderDelete !== null}
        onOpenChange={(open) => {
          if (!open && !deletingFolder) setPendingFolderDelete(null);
        }}
        title="Delete folder?"
        description={
          <>
            This permanently deletes every object (and all versions) under{" "}
            <span className="break-all font-mono text-[13px] text-foreground">
              {pendingFolderDelete?.bucket}/{pendingFolderDelete?.prefix}
            </span>
            . This cannot be undone.
          </>
        }
        confirmLabel={deletingFolder ? "Deleting…" : "Delete folder"}
        cancelLabel="Keep folder"
        destructive
        busy={deletingFolder}
        onConfirm={() => void confirmFolderDelete()}
      />

      <ObjectTagsDialog
        bucket={name}
        objectKey={tagsKey ?? ""}
        open={tagsKey !== null}
        onOpenChange={(open) => {
          if (!open) setTagsKey(null);
        }}
      />

      {lockKey !== null ? (
        <ObjectLockDialog
          bucket={name}
          objectKey={lockKey}
          open={lockKey !== null}
          onOpenChange={(open) => {
            if (!open) setLockKey(null);
          }}
        />
      ) : null}

      <Dialog
        open={copySource !== null}
        onOpenChange={(open) => {
          if (!open && !copying) setCopySource(null);
        }}
      >
        <DialogContent className="sm:max-w-lg">
          <form onSubmit={(e) => void submitCopy(e)} noValidate>
            <DialogHeader>
              <DialogTitle>{copyAsMove ? "Move object" : "Copy object"}</DialogTitle>
              <DialogDescription className="max-h-20 overflow-y-auto break-all">
                {copyAsMove ? "Moving" : "Copying"} from{" "}
                <span className="font-mono">
                  {copySource?.bucket}/{copySource?.key}
                </span>
              </DialogDescription>
            </DialogHeader>
            <div className="space-y-3 py-4">
              <div className="space-y-1.5">
                <Label htmlFor={`${filterId}-dest`}>Destination key</Label>
                <Input
                  id={`${filterId}-dest`}
                  value={copyDest}
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono"
                  aria-invalid={copyError ? true : undefined}
                  onChange={(e) => {
                    setCopyDest(e.target.value);
                    setCopyError(null);
                  }}
                />
                <FieldError>{copyError}</FieldError>
              </div>
              <label className="flex items-center gap-2 text-[13px]">
                <Checkbox
                  checked={copyAsMove}
                  onCheckedChange={(v) => setCopyAsMove(v === true)}
                />
                Move (delete the original after copying)
              </label>
            </div>
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setCopySource(null)}
                disabled={copying}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={copying}>
                {copying
                  ? copyAsMove
                    ? "Moving…"
                    : "Copying…"
                  : copyAsMove
                    ? "Move"
                    : "Copy"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      <Dialog
        open={folderTarget !== null}
        onOpenChange={
          creatingFolder
            ? undefined
            : (open) => {
                if (!open) setFolderTarget(null);
              }
        }
      >
        <DialogContent className="sm:max-w-md">
          <form onSubmit={(e) => void submitCreateFolder(e)} noValidate>
            <DialogHeader>
              <DialogTitle>New folder</DialogTitle>
              <DialogDescription>
                Creates an empty folder marker in{" "}
                <span className="font-mono">
                  {folderTarget
                    ? folderTarget.prefix || `${folderTarget.bucket}/`
                    : `${name}/`}
                </span>
                {"."} Folders are just key prefixes; uploading a file into one works
                without this.
              </DialogDescription>
            </DialogHeader>
            <div className="space-y-1.5 py-4">
              <Label htmlFor={`${filterId}-folder`}>Folder name</Label>
              <Input
                id={`${filterId}-folder`}
                value={folderName}
                autoFocus
                autoComplete="off"
                spellCheck={false}
                className="font-mono"
                aria-invalid={folderError ? true : undefined}
                onChange={(e) => {
                  setFolderName(e.target.value);
                  setFolderError(null);
                }}
              />
              <FieldError>{folderError}</FieldError>
            </div>
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setFolderTarget(null)}
                disabled={creatingFolder}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={creatingFolder}>
                {creatingFolder ? "Creating…" : "Create folder"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
