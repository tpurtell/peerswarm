//! One key for this host's saved screen and prompt hashes (item #153). A plain hash of short text can be guessed. It's
//! only for that. It isn't related to the operator token or the push keys, so changing those doesn't change it.

use crate::config::Workspace;
use hkdf::Hkdf;
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::Sha256;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

const KEY_LEN: usize = 32;

/// Not in `data/`, which the dashboard can serve.
fn key_path(ws: &Workspace) -> PathBuf {
    ws.work_dir.join("alert-hmac.key")
}

/// HMAC-SHA256 of `bytes` with this host's alert key. Each use needs its own fixed `label`, and different labels never
/// give the same result for the same bytes. The key file is made the first time. None if the key can't be used, for
/// example if its file is damaged or other users can read it. That file is never changed, so then nothing is compared.
pub fn alert_hmac(ws: &Workspace, label: &str, bytes: &[u8]) -> Option<[u8; 32]> {
    crate::config::ensure_test_workspace_paths_isolated(&ws.repo_root, &ws.state_dir, &ws.work_dir, &ws.db_path).ok()?;
    if ws.is_worker() {
        return None;
    }
    let key = load_or_create(&key_path(ws))?;
    let mut message = (label.len() as u64).to_le_bytes().to_vec();
    message.extend_from_slice(label.as_bytes());
    message.extend_from_slice(bytes);
    // HKDF's extract step is HMAC-SHA256, and its salt is the HMAC key.
    Some(Hkdf::<Sha256>::extract(Some(&key), &message).0.into())
}

fn load_or_create(path: &Path) -> Option<[u8; KEY_LEN]> {
    match load(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => {
            create(path).ok()?;
            load(path).ok()
        }
        key => key.ok(),
    }
}

/// Only a regular 0600 file that this user owns, with exactly one key in it. Never follows a link.
fn load(path: &Path) -> std::io::Result<[u8; KEY_LEN]> {
    // O_NONBLOCK, so opening a pipe here can't hang.
    let mut file = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(path)?;
    let meta = file.metadata()?;
    let refused = || std::io::Error::from(ErrorKind::InvalidData);
    let mine = meta.uid() == unsafe { libc::geteuid() };
    if !meta.is_file() || !mine || meta.mode() & 0o7777 != 0o600 || meta.len() != KEY_LEN as u64 {
        return Err(refused());
    }
    let mut key = [0u8; KEY_LEN];
    file.read_exact(&mut key)?;
    // All zeros is what a crash can leave behind. It's never a real key.
    if key == [0u8; KEY_LEN] { Err(refused()) } else { Ok(key) }
}

/// Write a whole new key to a temporary file, then link it into place. Unlike a rename, a link never replaces a file
/// that's already there. So when several processes start together, one key wins, and they all read that one.
fn create(path: &Path) -> std::io::Result<()> {
    let folder = path.parent().ok_or(ErrorKind::InvalidInput)?;
    let tmp = folder.join(format!(".alert-hmac.key.{}", uuid::Uuid::new_v4().simple()));
    let made = (|| {
        let mut key = [0u8; KEY_LEN];
        OsRng.fill_bytes(&mut key);
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        file.write_all(&key)?;
        file.sync_all()?;
        match std::fs::hard_link(&tmp, path) {
            Err(e) if e.kind() != ErrorKind::AlreadyExists => Err(e),
            _ => std::fs::File::open(folder)?.sync_all(),
        }
    })();
    let _ = std::fs::remove_file(&tmp);
    made
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    fn workspace(root: &Path) -> Workspace {
        crate::tmux::enable_process_test_tmux_isolation();
        let config = root.join("peerswarm.toml");
        if !config.exists() {
            std::fs::write(&config, "[project]\nname = \"test\"\nmaster = \"agy\"\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"m\"\n").unwrap();
        }
        let ws = Workspace::discover(Some(root)).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        ws
    }
    fn names(ws: &Workspace) -> Vec<String> {
        std::fs::read_dir(&ws.work_dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect()
    }

    #[test]
    fn alert_key_is_made_once_and_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = workspace(tmp.path());
        let first = alert_hmac(&ws, "a", b"text").unwrap();
        let meta = std::fs::symlink_metadata(key_path(&ws)).unwrap();
        assert!(meta.is_file() && meta.mode() & 0o7777 == 0o600 && meta.len() == 32 && meta.nlink() == 1);
        assert!(!key_path(&ws).starts_with(&ws.data_dir));
        assert_eq!(names(&ws), ["alert-hmac.key"], "no temporary files, and no operator keys");
        assert_eq!(alert_hmac(&ws, "a", b"text"), Some(first));
        // Other labels and bytes give other results, however the label and bytes are split.
        for (label, bytes) in [("b", &b"text"[..]), ("a", b"text2"), ("at", b"ext"), ("", b"atext"), ("a", b"")] {
            assert_ne!(alert_hmac(&ws, label, bytes), Some(first), "{label} {bytes:?}");
        }
        // Changing or removing the operator key file doesn't change it, and this never touches that file.
        let operator = crate::push::operator_keys_path(&ws);
        for text in ["{}", "damaged"] {
            std::fs::write(&operator, text).unwrap();
            assert_eq!(alert_hmac(&ws, "a", b"text"), Some(first));
            assert_eq!(std::fs::read_to_string(&operator).unwrap(), text);
        }
        // A known HMAC-SHA256 answer, checked another way: RFC 4231, test case 2.
        let known: [u8; 32] = Hkdf::<Sha256>::extract(Some(b"Jefe"), b"what do ya want for nothing?").0.into();
        let hex: String = known.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
    }

    #[test]
    fn alert_key_files_that_cannot_be_trusted_are_refused_and_never_changed() {
        let key = [7u8; KEY_LEN];
        for (why, bytes, mode) in [("empty", &[][..], 0o600), ("too short", &key[..31], 0o600), ("too long", &[7u8; 33][..], 0o600),
            ("all zeros", &[0u8; 32][..], 0o600), ("other users can read it", &key[..], 0o644), ("group can read it", &key[..], 0o640), ("read-only", &key[..], 0o400)] {
            let tmp = tempfile::tempdir().unwrap();
            let ws = workspace(tmp.path());
            let path = key_path(&ws);
            std::fs::write(&path, bytes).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            for _ in 0..2 { assert_eq!(alert_hmac(&ws, "a", b"text"), None, "{why}"); }
            assert_eq!((std::fs::read(&path).unwrap().as_slice(), std::fs::metadata(&path).unwrap().mode() & 0o7777), (bytes, mode), "{why}");
            assert_eq!(names(&ws), ["alert-hmac.key"], "{why}");
        }
        // A link, even to a good key, a folder and a pipe. None may hang or be replaced.
        let tmp = tempfile::tempdir().unwrap();
        let ws = workspace(tmp.path());
        let (path, other) = (key_path(&ws), tmp.path().join("other.key"));
        std::fs::write(&other, key).unwrap();
        std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        assert_eq!(alert_hmac(&ws, "a", b"text"), None, "a link");
        assert!(std::fs::symlink_metadata(&path).unwrap().is_symlink() && std::fs::read(&other).unwrap() == key);
        let dangling = workspace(tempfile::tempdir().unwrap().keep().as_path());
        std::os::unix::fs::symlink("missing.key", key_path(&dangling)).unwrap();
        assert_eq!(alert_hmac(&dangling, "a", b"text"), None, "a link to nothing");
        assert!(std::fs::symlink_metadata(key_path(&dangling)).unwrap().is_symlink() && !dangling.work_dir.join("missing.key").exists());
        for pipe in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let ws = workspace(tmp.path());
            if pipe {
                let name = std::ffi::CString::new(key_path(&ws).to_str().unwrap()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            } else {
                std::fs::create_dir(key_path(&ws)).unwrap();
            }
            assert_eq!(alert_hmac(&ws, "a", b"text"), None, "pipe={pipe}");
        }
        // No folder: nothing is created.
        let tmp = tempfile::tempdir().unwrap();
        let ws = workspace(tmp.path());
        std::fs::rename(&ws.work_dir, ws.work_dir.with_extension("moved")).unwrap();
        assert!(alert_hmac(&ws, "a", b"text").is_none() && !ws.work_dir.exists());
    }

    #[test]
    fn alert_key_is_the_same_for_processes_and_threads_that_start_together() {
        const CHILD: &str = "ALERT_KEY_TEST_CHILD";
        if let Some(root) = std::env::var_os(CHILD) {
            let root = PathBuf::from(root);
            let ws = workspace(&root);
            let start = std::time::Instant::now();
            while !root.join("go").exists() && start.elapsed().as_secs() < 20 { std::hint::spin_loop(); }
            let mac = alert_hmac(&ws, "a", b"text").unwrap();
            std::fs::write(root.join(format!("mac.{}", std::process::id())), mac).unwrap();
            return;
        }
        for _ in 0..5 {
            let tmp = tempfile::tempdir().unwrap();
            let ws = workspace(tmp.path());
            let children: Vec<_> = (0..8).map(|_| std::process::Command::new(std::env::current_exe().unwrap())
                .args(["alert_key::tests::alert_key_is_the_same_for_processes_and_threads_that_start_together", "--exact"])
                .env(CHILD, tmp.path()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null()).spawn().unwrap()).collect();
            std::thread::sleep(std::time::Duration::from_millis(300));
            std::fs::write(tmp.path().join("go"), "").unwrap();
            let start = Arc::new(Barrier::new(8));
            let threads: Vec<_> = (0..8).map(|_| {
                let (ws, start) = (ws.clone(), Arc::clone(&start));
                std::thread::spawn(move || { start.wait(); alert_hmac(&ws, "a", b"text").unwrap() })
            }).collect();
            let mut macs: Vec<Vec<u8>> = threads.into_iter().map(|t| t.join().unwrap().to_vec()).collect();
            for mut child in children { assert!(child.wait().unwrap().success()); }
            for entry in std::fs::read_dir(tmp.path()).unwrap().flatten() {
                if entry.file_name().to_string_lossy().starts_with("mac.") { macs.push(std::fs::read(entry.path()).unwrap()); }
            }
            assert_eq!(macs.len(), 16);
            macs.dedup();
            assert_eq!(macs.len(), 1, "more than one key was used");
            assert_eq!(names(&ws), ["alert-hmac.key"]);
        }
    }
}
