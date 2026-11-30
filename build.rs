use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=PEERSWARM_GIT_SHA");
    if let Ok(explicit) = std::env::var("PEERSWARM_GIT_SHA") {
        let t = explicit.trim();
        if !t.is_empty() {
            println!("cargo:rustc-env=PEERSWARM_GIT_SHA={t}");
            return;
        }
    }
    let sha = Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=PEERSWARM_GIT_SHA={sha}");
}
