use std::path::{Path, PathBuf};

/// Resolve the `.git` directory strictly for THIS crate's own `manifest_dir` (handling normal
/// checkouts, linked worktrees, and submodules where `manifest_dir/.git` is a `gitdir:` file).
/// Never climbs into enclosing parent repositories (Review #283 NIT 5): an unpacked `git archive`
/// inside another repository has no local `.git` and cleanly reports `"unknown"`.
pub(crate) fn resolve_local_git_dir(manifest_dir: &Path) -> Option<PathBuf> {
    let dot_git = manifest_dir.join(".git");
    if dot_git.is_dir() {
        return Some(dot_git);
    }
    if dot_git.is_file() {
        if let Ok(contents) = std::fs::read_to_string(&dot_git) {
            if let Some(rest) = contents
                .lines()
                .find_map(|l| l.trim().strip_prefix("gitdir:"))
            {
                let rel = PathBuf::from(rest.trim());
                return Some(if rel.is_absolute() {
                    rel
                } else {
                    manifest_dir.join(rel)
                });
            }
        }
    }
    None
}

/// Collect the nearest existing ref file or ancestor directory strictly INSIDE `stop_at`
/// (`git_dir` / `common`) for `cargo:rerun-if-changed`.
///
/// Review #311 [IMPORTANT]:
/// - Checks `d == stop_at || !d.starts_with(stop_at)` BEFORE `d.exists()` so Cargo NEVER watches
///   `git_dir` or `common` recursively (which would trigger rebuilds on `index`, `logs/`, `objects/`).
/// - For a packed namespaced branch such as `refs/heads/feature/x` whose `refs/heads/feature/`
///   directory does not exist yet, walking up lands on `refs/heads` (strictly inside `stop_at`)
///   and watches `refs/heads` so creating the new loose ref triggers a rebuild.
/// - If `refs/heads` and `refs/` are both absent (e.g. minimal/bare repo without `refs/`), this
///   stops before `stop_at` without emitting a directory watch and relies on `HEAD` + `packed-refs`.
fn collect_rerun_for_ref_or_ancestor(ref_path: &Path, stop_at: &Path, out: &mut Vec<PathBuf>) {
    if ref_path.exists() {
        out.push(ref_path.to_path_buf());
        return;
    }
    let mut dir = ref_path.parent();
    while let Some(d) = dir {
        if d == stop_at || !d.starts_with(stop_at) {
            break;
        }
        if d.exists() {
            out.push(d.to_path_buf());
            break;
        }
        dir = d.parent();
    }
}

/// Compute the exact list of paths that `build.rs` should emit as `cargo:rerun-if-changed=...`.
/// Shared verbatim between `build.rs` (via `include!`) and unit tests so every case is tested directly.
pub(crate) fn collect_git_rerun_hints(manifest_dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Some(git_dir) = resolve_local_git_dir(manifest_dir) else {
        return out;
    };
    let head = git_dir.join("HEAD");
    if head.exists() {
        out.push(head.clone());
    }
    let commondir_file = git_dir.join("commondir");
    let common_opt = std::fs::read_to_string(&commondir_file).ok().map(|cd| {
        let cd_path = PathBuf::from(cd.trim());
        if cd_path.is_absolute() {
            cd_path
        } else {
            git_dir.join(cd_path)
        }
    });
    if let Ok(head_txt) = std::fs::read_to_string(&head) {
        if let Some(ref_rel) = head_txt.trim().strip_prefix("ref:") {
            let ref_rel = ref_rel.trim();
            if let Some(ref common) = common_opt {
                // Linked worktree: branch refs live ONLY under `commondir`, never under the
                // worktree's own `git_dir` (Review #311 [IMPORTANT]).
                collect_rerun_for_ref_or_ancestor(&common.join(ref_rel), common, &mut out);
            } else {
                collect_rerun_for_ref_or_ancestor(&git_dir.join(ref_rel), &git_dir, &mut out);
            }
        }
    }
    if let Some(ref common) = common_opt {
        let common_packed = common.join("packed-refs");
        if common_packed.exists() {
            out.push(common_packed);
        }
    }
    let packed = git_dir.join("packed-refs");
    if packed.exists() {
        out.push(packed);
    }
    out
}
