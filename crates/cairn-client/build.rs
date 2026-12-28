//! Embed one version for the standalone client and the server that includes it.

/// Bake the user-facing version into the binary via an `OUT_DIR` file, `include_str!`'d as the
/// `CAIRN_VERSION` const (see `lib.rs`), consumed by clap (`cairn --version`) and by `SystemInfo`
/// (`GET /system`, the console footer).
///
/// A **release** build injects the calendar version (`vYYYY.MM.DD[.revision]`) via `CAIRN_RELEASE_VERSION`; the
/// release workflow computes that once and threads it into both the binaries and the git tag, so the
/// binary and the release it ships in always agree. A **local/dev** build has no such env, so it
/// reports the crate version with a `-dev` marker plus the short git commit for traceability — a dev
/// build is never mistaken for a release. The crate's own `CARGO_PKG_VERSION` (`0.1.0`) is never the
/// user-facing string on its own.
///
/// Deliberately a file, **not** `cargo:rustc-env`: a `rustc-env` named `CAIRN_VERSION` also lands in
/// the runtime environment of `cargo run`/`cargo test`, where the server's strict `CAIRN_*` config
/// parser (`deny_unknown_fields`) would reject it as an unknown key. The file keeps the version out
/// of the environment entirely.
fn main() {
    println!("cargo:rerun-if-env-changed=CAIRN_RELEASE_VERSION");
    let version = match std::env::var("CAIRN_RELEASE_VERSION") {
        Ok(v) if !v.trim().is_empty() => v.trim().to_owned(),
        _ => {
            let base = std::env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.0.0".to_owned());
            match git_short_sha() {
                Some(sha) => format!("{base}-dev+g{sha}"),
                None => format!("{base}-dev"),
            }
        }
    };
    let out = std::path::Path::new(&std::env::var("OUT_DIR").expect("OUT_DIR set by cargo"))
        .join("version.txt");
    std::fs::write(&out, &version).expect("write version.txt");
}

/// The short HEAD commit for a dev build, best-effort. A build from a source tarball (no git) or
/// without `git` on PATH simply omits the suffix. Rerun the script whenever the commit changes (see
/// the watch list below) so an incremental dev rebuild picks up the new hash.
fn git_short_sha() -> Option<String> {
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git").args(args).output().ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    // Rerun the script when the commit changes. Watching HEAD ALONE is not enough: a commit or a
    // `git merge --ff-only` on the CURRENT branch moves the branch ref (`refs/heads/<branch>`), while
    // HEAD is a symbolic ref whose own bytes do not change — so a build that watched only HEAD kept a
    // stale hash after any same-branch advance. Watch three things, each only if it EXISTS (a
    // non-existent `rerun-if-changed` path makes cargo rerun on EVERY build): HEAD (branch switches +
    // detached-HEAD moves), the resolved branch ref (same-branch commits while the ref is loose), and
    // packed-refs (same, once `git gc`/fetch has packed the ref away). `--git-path` resolves each
    // correctly even from a worktree or a non-root package dir.
    let watch = |path: Option<String>| {
        if let Some(p) = path.filter(|p| std::path::Path::new(p).exists()) {
            println!("cargo:rerun-if-changed={p}");
        }
    };
    watch(git(&["rev-parse", "--git-path", "HEAD"]));
    if let Some(branch_ref) = git(&["symbolic-ref", "--quiet", "HEAD"]) {
        watch(git(&["rev-parse", "--git-path", &branch_ref]));
    }
    watch(git(&["rev-parse", "--git-path", "packed-refs"]));
    git(&["rev-parse", "--short=8", "HEAD"])
}
