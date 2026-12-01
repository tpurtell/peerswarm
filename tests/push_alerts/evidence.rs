//! Item #153: the exact text that today's code already saves in `peers.status_evidence` and copies to the snapshot.
//! This same file was also run on the base commit, so it shows that item #153 doesn't add any. It isn't a test for leaks.
use super::*;

#[test]
fn saved_evidence_is_exactly_what_the_base_saves() {
    in_own_process("evidence::saved_evidence_is_exactly_what_the_base_saves", || {
        let rule = "─".repeat(60);
        let token = format!("ghp_{}", "QZxj7KVw".repeat(5));
        for (why, command, reason, want) in [
            ("a short reason, so the command is saved too", "quillfeather", "Example zebrawood", "Bash command quillfeather Example zebrawood"),
            ("a 3-row reason, so it isn't", "quillfeather", "Example one\n two\n three", "Example one two three"),
            ("a known kind of secret is removed", token.as_str(), "Example zebrawood", "Bash command [REDACTED:github_token] Example zebrawood"),
        ] {
            let text = format!("Example output\n{rule}\n Bash command\n\n   {command}\n\n {reason}\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n\n Esc to cancel · Tab to amend");
            let mut peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", &text)]);
            let _hook = push::install_test_push_hook(|_| Ok(()));
            let start = Instant::now();
            while !tmux::capture_pane(&peer.target, 0).unwrap().contains("Tab to amend") {
                assert!(start.elapsed() < Duration::from_secs(10), "{why}: never shown");
                thread::sleep(Duration::from_millis(20));
            }
            server::collect_once(&peer.ws, &mut peer.conn, false, false, false, false);
            let saved: String = peer.conn.query_row("SELECT status_evidence FROM peers WHERE id='claude'", [], |r| r.get(0)).unwrap();
            let snapshot: serde_json::Value = serde_json::from_str(&server::build_snapshot_json(&peer.ws).unwrap()).unwrap();
            let shown = snapshot["peers"].as_array().unwrap().iter().find(|p| p["id"] == "claude").unwrap()["status_evidence"].clone();
            println!("APPROVAL evidence, {why}: {saved:?}");
            assert_eq!((saved.as_str(), shown.as_str()), (want, Some(want)), "{why}");
        }
    });
}
