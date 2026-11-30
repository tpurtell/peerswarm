use std::path::PathBuf;
use std::process::Command;

#[allow(dead_code)]
mod build_git_hints {
    include!("src/build_git_hints.rs");
}

fn main() {
    // Build-info ONLY (never used for compatibility or deploy proof — use verified source + binary SHA-256).
    println!("cargo:rerun-if-env-changed=PEERSWARM_GIT_SHA");
    if let Ok(explicit) = std::env::var("PEERSWARM_GIT_SHA") {
        let t = explicit.trim();
        // Review #307 NIT 1: validate charset & length to prevent Cargo directive injection.
        if !t.is_empty()
            && t.len() <= 64
            && t.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '+'))
        {
            println!("cargo:rustc-env=PEERSWARM_GIT_SHA={t}");
            return;
        }
        if !t.is_empty() {
            println!("cargo:warning=ignoring invalid PEERSWARM_GIT_SHA override");
        }
    }

    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    for hint in build_git_hints::collect_git_rerun_hints(&manifest_dir) {
        println!("cargo:rerun-if-changed={}", hint.display());
    }

    // Only query git when the crate's own `manifest_dir` has a `.git` dir/file.
    // Unpacked source archives (even inside another git repo) cleanly report `"unknown"`.
    let sha = if let Some(git_dir) = build_git_hints::resolve_local_git_dir(&manifest_dir) {
        Command::new("git")
            .arg("--git-dir")
            .arg(&git_dir)
            .args(["rev-parse", "--short=12", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_string())
    } else {
        "unknown".to_string()
    };
    println!("cargo:rustc-env=PEERSWARM_GIT_SHA={sha}");
}
