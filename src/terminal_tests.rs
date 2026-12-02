//! Private tmux servers and fake CLIs only. `cat` in raw mode writes down the exact bytes it gets.

use super::*;
use crate::tmux::ScopedTestTmuxSocket;
use std::path::Path;
use std::thread::sleep;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct Fx {
    // Dropped first, while the folder is still there.
    scratch: ScopedTestTmuxSocket,
    tmp: tempfile::TempDir,
    ws: Workspace,
    conn: Connection,
}

const RECORD: &str = "stty raw -echo; exec cat >> keys";

fn fx() -> Fx {
    let mut scratch = ScopedTestTmuxSocket::new().unwrap();
    scratch.preflight_start_scratch_server("terminal-sentinel").unwrap();
    let tmp = tempfile::TempDir::new().unwrap();
    let cli = tmp.path().join("fake-cli.sh");
    std::fs::write(&cli, "#!/bin/sh\nexec sleep 60\n").unwrap();
    let peers: String = ["claude", "codex", "agy"]
        .map(|p| format!("[peers.{p}]\ncli = \"{p}\"\nvendor = \"example\"\nmodel = \"example\"\nexecutable = \"{}\"\n\n", cli.display()))
        .concat();
    std::fs::write(
        tmp.path().join("peerswarm.toml"),
        format!("[project]\nname = \"t\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"codex\"\n\n[tmux]\nlayout = \"sessions\"\nsession_name = \"t\"\n\n[terminal]\ncontrol = true\n\n{peers}"),
    )
    .unwrap();
    let ws = Workspace::discover(Some(tmp.path())).unwrap();
    crate::state::init_workspace(&ws, true).unwrap();
    let conn = db::open_workspace_db(&ws).unwrap();
    Fx { scratch, tmp, ws, conn }
}

impl Fx {
    fn tmux(&self, args: &[&str]) -> String {
        let out = tmux::tmux_cmd(args).unwrap();
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim_end().to_string()
    }
    /// Start `script` as this peer's CLI in an 80x50 pane.
    fn start(&mut self, peer: &str, script: &str) -> LivePane {
        let session = self.ws.tmux_target_for(peer);
        self.scratch.track_session(&session);
        std::fs::write(self.path("keys"), "").unwrap();
        let run = format!("cd '{}'; {script}", self.tmp.path().display());
        self.tmux(&["new-session", "-d", "-x", "80", "-y", "50", "-s", &session, &run]);
        sleep(ms(500));
        find_pane(&self.ws, peer).unwrap()
    }
    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }
    fn show(&mut self, peer: &str, screen: &str) -> LivePane {
        std::fs::write(self.path("screen"), screen).unwrap();
        self.start(peer, &format!("cat screen; {RECORD}"))
    }
    fn got(&self) -> Vec<u8> {
        std::fs::read(self.path("keys")).unwrap()
    }
    /// The bytes received after `from`, once there are as many as `want`, or after 1 second.
    fn got_after(&self, from: usize, want: usize) -> Vec<u8> {
        for _ in 0..100 {
            if self.got().len() >= from + want {
                break;
            }
            sleep(ms(10));
        }
        self.got()[from..].to_vec()
    }
    fn sign_in(&self, name: &str) -> Operator {
        let keys = crate::push::ensure_operator_keys(&self.ws).unwrap();
        let hash = auth::sha256_hex(name.as_bytes());
        let now = crate::models::now_iso();
        self.conn
            .execute(
                "INSERT INTO operator_sessions (id, token_hash, op_token_hash, via, label, created_at, last_used_at, renewed_at, user_agent, device_label)
                 VALUES (?1, ?2, ?3, 'token', 'test', ?4, ?4, ?4, '', 'test')",
                params![name, hash, auth::sha256_hex(keys.operator_token.as_bytes()), now],
            )
            .unwrap();
        Operator { session_hash: hash, session_id: name.to_string() }
    }
    fn sign_out(&self, who: &Operator) {
        self.conn.execute("UPDATE operator_sessions SET revoked_at = 'now' WHERE id = ?1", params![who.session_id]).unwrap();
    }
    fn pane(&self, peer: &str) -> String {
        find_pane(&self.ws, peer).unwrap().opaque(peer)
    }
    fn post(&self, who: &Operator, what: &str, body: Value) -> Reply {
        post(&self.ws, &self.conn, who, &format!("/api/terminal/{what}"), body.to_string().as_bytes())
    }
    fn take(&self, who: &Operator, peer: &str, from_other: bool) -> std::result::Result<String, AuthError> {
        let r = self.post(who, "control", json!({ "peer": peer, "pane": self.pane(peer), "action": "take", "from_other": from_other }))?;
        Ok(r["control"].as_str().unwrap().to_string())
    }
    fn send(&self, who: &Operator, pane: &str, control: &str, seq: u64, keys: Value) -> Reply {
        self.post(who, "keys", json!({ "peer": "claude", "pane": pane, "control": control, "seq": seq, "keys": keys }))
    }
    fn controlled(&self) -> bool {
        operator_has_control(&self.conn, "claude").unwrap()
    }
    fn can_type(&self, peer: &str) -> bool {
        tmux::try_peer_input_lock(&self.ws, &self.conn, peer).unwrap().is_some()
    }
    fn set_row(&self, value: &str) {
        db::set_meta(&self.conn, &lease_key("claude"), value).unwrap();
    }
}

fn code(r: Reply) -> &'static str {
    r.err().map_or("ok", |e| e.code)
}

#[test]
fn text_arrives_exactly_and_never_becomes_a_tmux_command() {
    let mut f = fx();
    let pane = f.start("claude", RECORD);
    let before = f.tmux(&["list-sessions", "-F", "#{session_name} #{session_windows}"]);
    let no = f.path("no");
    let mut texts: Vec<String> = (32..127u8).flat_map(|c| [(c as char).to_string(), format!("{}; kill-session", c as char)]).collect();
    for t in [
        ";", "a;", r"\;", "'\"`", "#{pane_pid}", "$HOME ~ {a} %1 %%", "-l", "--", " ; kill-session -t t-claude ; ", "Enter",
        "' ; new-window ; '", "} ; new-window ; {", "é", "e\u{301}", "日本語", "🙂", "👩‍💻", "🇳🇿", "\u{a0}", "𝔘",
    ] {
        texts.push(t.to_string());
    }
    texts.push(format!("#(touch {})", no.display()));
    texts.push(format!("$(touch {0})`touch {0}`", no.display()));
    for _ in 0..400 {
        let n = rand::random::<u32>() % 40 + 1;
        texts.push((0..n).filter_map(|_| char::from_u32(rand::random::<u32>() % 0x1_f700)).filter(|c| !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}')).collect());
    }
    texts.retain(|t| !t.is_empty());
    for size in [1999, MAX_TEXT_BYTES] {
        texts.push("x".repeat(size));
    }
    let mut at = 0;
    for t in &texts {
        // the same checks and the same whole command as a request
        let send = key_to_send(&KeyInput { text: Some(t.clone()), key: None, ctrl: false, alt: false, shift: false }).unwrap_or_else(|e| panic!("{t:?}: {}", e.message));
        assert!(matches!(press(&pane, &send_command(&pane, &send), false), Pressed::Sent), "{t:?}");
        assert_eq!(f.got_after(at, t.len()), t.as_bytes(), "{t:?}");
        at += t.len();
    }
    // the largest amount tested directly, also through the whole command
    let big = Send::Bytes(vec![b'y'; 4000]);
    assert!(matches!(press(&pane, &send_command(&pane, &big), false), Pressed::Sent));
    assert_eq!(f.got_after(at, 4000), vec![b'y'; 4000]);
    assert_eq!(f.tmux(&["list-sessions", "-F", "#{session_name} #{session_windows}"]), before);
    assert!(!no.exists());

    // refused, and nothing is sent: control characters, new lines, too much text, and text that isn't UTF-8
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    let (opaque, mut seq, at) = (f.pane("claude"), 0, f.got().len());
    for bad in ["a\nb", "\r", "\t", "\u{1b}", "\u{0}", "\u{7f}", "\u{85}", "\u{9b}A", "\u{2028}", "", &"x".repeat(MAX_TEXT_BYTES + 1)] {
        seq += 1;
        let r = f.send(&who, &opaque, &control, seq, json!([{ "text": bad }]));
        assert!(matches!(code(r), "bad_key" | "bad_request"), "{bad:?}");
    }
    let e = post(&f.ws, &f.conn, &who, "/api/terminal/keys", b"{\"peer\":\"claude\",\"keys\":[{\"text\":\"S3CRET\xff\"}]}").unwrap_err();
    assert_eq!((e.code, e.message.contains("S3CRET")), ("bad_request", false));
    sleep(ms(100));
    assert_eq!(f.got().len(), at);
}

#[test]
fn only_keys_that_tmux_sends_correctly_are_allowed() {
    let mut f = fx();
    let pane = f.start("claude", RECORD);
    let key = |key: &str, m: u8| KeyInput { text: None, key: Some(key.to_string()), shift: m & 1 != 0, alt: m & 2 != 0, ctrl: m & 4 != 0 };
    let mut want: Vec<(String, u8, Vec<u8>)> = Vec::new();
    let mut add = |k: &str, m: u8, bytes: &[u8]| want.push((k.to_string(), m, bytes.to_vec()));
    for (k, b) in [("enter", 0x0d), ("tab", 0x09), ("escape", 0x1b), ("backspace", 0x7f)] {
        add(k, 0, &[b]);
        add(k, 2, &[0x1b, b]);
    }
    add("tab", 1, b"\x1b[Z");
    // plain, then the two parts around the modifier number
    for (k, plain, a, z) in [
        ("up", "\x1b[A", "\x1b[1;", "A"), ("down", "\x1b[B", "\x1b[1;", "B"), ("right", "\x1b[C", "\x1b[1;", "C"), ("left", "\x1b[D", "\x1b[1;", "D"),
        ("home", "\x1b[1~", "\x1b[1;", "H"), ("end", "\x1b[4~", "\x1b[1;", "F"), ("delete", "\x1b[3~", "\x1b[3;", "~"),
        ("pageup", "\x1b[5~", "\x1b[5;", "~"), ("pagedown", "\x1b[6~", "\x1b[6;", "~"),
        ("f1", "\x1bOP", "\x1b[1;", "P"), ("f2", "\x1bOQ", "\x1b[1;", "Q"), ("f3", "\x1bOR", "\x1b[1;", "R"), ("f4", "\x1bOS", "\x1b[1;", "S"),
        ("f5", "\x1b[15~", "\x1b[15;", "~"), ("f6", "\x1b[17~", "\x1b[17;", "~"), ("f7", "\x1b[18~", "\x1b[18;", "~"), ("f8", "\x1b[19~", "\x1b[19;", "~"),
        ("f9", "\x1b[20~", "\x1b[20;", "~"), ("f10", "\x1b[21~", "\x1b[21;", "~"), ("f11", "\x1b[23~", "\x1b[23;", "~"), ("f12", "\x1b[24~", "\x1b[24;", "~"),
    ] {
        add(k, 0, plain.as_bytes());
        for m in 1..8 {
            add(k, m, format!("{a}{}{z}", m + 1).as_bytes());
        }
    }
    for c in 32..127u8 {
        let k = (c as char).to_string();
        add(&k, 2, &[0x1b, c]);
        let ctrl = match c {
            b'a'..=b'z' | b'A'..=b'Z' | b'@' | b'[' | b'\\' | b']' | b'^' | b'_' => Some(c & 0x1f),
            b' ' => Some(0),
            b'/' => Some(0x1f),
            b'?' => Some(0x7f),
            _ => None,
        };
        match ctrl {
            Some(b) => {
                add(&k, 4, &[b]);
                add(&k, 6, &[0x1b, b]);
            }
            None => {
                for m in [4, 6] {
                    assert_eq!(key_to_send(&key(&k, m)).unwrap_err().code, "unsupported_key", "{k} {m}");
                }
            }
        }
    }
    let mut at = 0;
    for (k, m, bytes) in &want {
        let send = key_to_send(&key(k, *m)).unwrap_or_else(|e| panic!("{k} {m}: {}", e.message));
        assert!(matches!(press(&pane, &send_command(&pane, &send), false), Pressed::Sent), "{k} {m}");
        assert_eq!(&f.got_after(at, bytes.len()), bytes, "{k} {m}");
        at += bytes.len();
    }
    println!("TERMINAL KEYS: {} combinations arrived exactly", want.len());
    for k in ["enter", "tab", "escape", "backspace"] {
        for m in [1, 3, 4, 5, 6, 7] {
            if (k, m) != ("tab", 1) {
                assert_eq!(key_to_send(&key(k, m)).unwrap_err().code, "unsupported_key", "{k} {m}");
            }
        }
    }
    for k in ["C-c", "Enter", "a", "aa", "é", "", ";kill-session", "BSpace ; kill-session"] {
        assert_eq!(key_to_send(&key(k, 0)).unwrap_err().code, "bad_key", "{k}");
    }
    sleep(ms(100));
    assert_eq!(f.got().len(), at);
}

#[test]
fn the_screen_is_exact_in_one_read() {
    for alternate in ["", "\x1b[?1049h\x1b[2J\x1b[H"] {
        let mut f = fx();
        let long = "y".repeat(90);
        let pane = f.show("claude", &format!("{alternate}wide 日本 x\n\x1b[44mblue   \x1b[0m\n\x1b[7mpicked\x1b[0m \x1b[38;2;1;2;3mrgb\x1b[0m\n{long}\n\n\x1b(0lqk\x1b(B|\n日> "));
        let seen = look(&pane, "claude").unwrap().unwrap();
        let s = &seen.screen;
        assert_eq!((s.cols, s.height, s.rows.len(), s.cursor_x, s.cursor_y, s.copy_mode, seen.cursor_on), (80, 50, 50, 4, 7, false, true));
        // a wrapped line stays two rows, and blank rows stay
        assert_eq!(s.rows[..6], ["wide 日本 x", "blue", "picked rgb", &"y".repeat(80), &"y".repeat(10), ""].map(String::from));
        let rows: Vec<&str> = seen.ansi.split('\n').collect();
        assert!(rows[1].contains("\x1b[44mblue   \x1b[49m"), "{:?}", rows[1]);
        assert!(rows[2].starts_with("\x1b[7mpicked\x1b[0m") && rows[2].contains("\x1b[38;2;1;2;3mrgb"), "{:?}", rows[2]);
        // the same screen that the known options were built for
        let theirs = crate::situations::look_now(&f.ws, &f.conn, "claude").unwrap().1.screen;
        assert!(theirs == *s, "situations::look_now reads the same screen");
        // the same rows as tmux's own plain capture
        let plain = f.tmux(&["capture-pane", "-p", "-t", &pane.id]);
        assert_eq!(s.rows.join("\n").trim_end(), plain.trim_end());
        // the cursor alone changes the hash
        let tty = f.tmux(&["display-message", "-p", "-t", &pane.id, "#{pane_tty}"]);
        std::fs::write(&tty, "\x1b[1C").unwrap();
        sleep(ms(200));
        let moved = look(&pane, "claude").unwrap().unwrap();
        assert!(moved.ansi == seen.ansi && moved.hash != seen.hash);
        // the page gets the rows only when something changed, and looking never takes control
        let who = f.sign_in("s1");
        let v = screen(&f.ws, &f.conn, &who, "claude", "").unwrap();
        assert_eq!((v["ansi"].as_str(), v["options"].as_array().map(Vec::len)), (Some(moved.ansi.as_str()), Some(0)));
        assert!(screen(&f.ws, &f.conn, &who, "claude", v["hash"].as_str().unwrap()).unwrap().get("ansi").is_none());
        assert!(!f.controlled());
        assert_eq!(f.got(), b"");
    }
}

#[test]
fn copy_mode_refuses_keys_and_can_be_left() {
    let mut f = fx();
    let pane = f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    let leave = |seq: u64| f.post(&who, "keys", json!({ "peer": "claude", "pane": opaque, "control": control, "seq": seq, "leave_copy_mode": true }));
    let in_mode = || f.tmux(&["display-message", "-p", "-t", &pane.id, "#{pane_in_mode}"]);
    assert_eq!(code(leave(1)), "not_ready", "it isn't in copy mode");
    f.tmux(&["copy-mode", "-t", &pane.id]);
    let seen = look(&pane, "claude").unwrap().unwrap();
    assert!(seen.mode == "copy-mode" && seen.screen.copy_mode && !can_offer(&seen));
    assert_eq!(code(f.send(&who, &opaque, &control, 2, json!([{ "key": "escape" }, { "text": "q" }]))), "copy_mode");
    assert_eq!(in_mode(), "1");
    assert_eq!(leave(3).unwrap()["result"], "sent");
    assert_eq!((in_mode().as_str(), code(leave(4))), ("0", "not_ready"));
    // keys that would go to other panes too
    f.tmux(&["set-option", "-p", "-t", &pane.id, "synchronize-panes", "on"]);
    assert_eq!(code(f.send(&who, &opaque, &control, 5, json!([{ "text": "x" }]))), "not_ready");
    sleep(ms(150));
    assert_eq!(f.got(), b"");
}

#[test]
fn keys_need_the_same_pane_and_process() {
    let mut f = fx();
    let old = f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    assert_eq!(f.send(&who, &opaque, &control, 1, json!([{ "text": "ok" }])).unwrap()["result"], "sent");
    assert_eq!(f.got_after(0, 2), b"ok");

    // the same pane with a new process
    f.tmux(&["respawn-pane", "-k", "-t", &old.id, &format!("cd '{}'; {RECORD}", f.tmp.path().display())]);
    sleep(ms(500));
    let new = find_pane(&f.ws, "claude").unwrap();
    assert!(new.id == old.id && new.pid != old.pid);
    assert_eq!(code(f.send(&who, &opaque, &control, 2, json!([{ "key": "enter" }]))), "pane_changed");
    let enter = |p: &LivePane| press(p, &send_command(p, &Send::Named("Enter".into())), false);
    assert!(matches!(enter(&old), Pressed::Refused("changed")));
    let reused = LivePane { start_ticks: new.start_ticks + 1, ..new.clone() };
    assert!(matches!(enter(&reused), Pressed::Refused("changed")), "the process ID was used again");
    // tmux's own check, which the check before it can't replace: a process that isn't the pane's
    let me = crate::proc_util::current_pid_and_ticks();
    assert!(matches!(enter(&LivePane { pid: me.0, start_ticks: me.1, ..new.clone() }), Pressed::Refused("changed")));
    assert!(look(&old, "claude").unwrap().is_none());
    // control can be taken again for the new one
    let control = f.take(&who, "claude", false).unwrap();
    assert_eq!(f.send(&who, &new.opaque("claude"), &control, 1, json!([{ "text": "new" }])).unwrap()["result"], "sent");
    assert_eq!(f.got_after(0, 5), b"oknew");

    // names that only start the same are never used, and two panes are unclear
    f.scratch.track_session("t-codex-helper");
    f.tmux(&["new-session", "-d", "-s", "t-codex-helper", "sleep 60"]);
    assert_eq!(find_pane(&f.ws, "codex").err().unwrap().code, "no_pane");
    f.tmux(&["split-window", "-d", "-t", &new.id, "sleep 60"]);
    assert_eq!(code(f.send(&who, &new.opaque("claude"), &control, 2, json!([{ "key": "enter" }]))), "unclear_pane");
    sleep(ms(150));
    assert_eq!(f.got(), b"oknew");
}

#[test]
fn a_request_number_is_used_only_once() {
    let mut f = fx();
    f.start("claude", RECORD);
    let (who, other) = (f.sign_in("s1"), f.sign_in("s2"));
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    let send = |seq: u64| code(f.send(&who, &opaque, &control, seq, json!([{ "text": "a" }])));
    assert_eq!([send(0), send(1), send(1), send(3), send(2)], ["repeated", "ok", "repeated", "out_of_order", "ok"]);
    // a refused request uses its number too
    assert_eq!(code(f.send(&who, &opaque, &control, 3, json!([{ "key": "enter", "ctrl": true }]))), "unsupported_key");
    assert_eq!([send(3), send(4)], ["repeated", "ok"]);
    assert_eq!(code(f.send(&other, &opaque, &control, 5, json!([{ "text": "b" }]))), "control_ended", "another session");
    assert_eq!(code(f.send(&who, &opaque, "made up", 5, json!([{ "text": "b" }]))), "control_ended");
    // a new control starts again, and the old one is dead
    let newer = f.take(&who, "claude", false).unwrap();
    assert_eq!([send(5), code(f.send(&who, &opaque, &newer, 1, json!([{ "text": "c" }])))], ["control_ended", "ok"]);
    sleep(ms(150));
    assert_eq!(f.got(), b"aaac");
    // a server restart forgets every control
    controls().remove(&slot(&f.ws, "claude")); // only this test's: every test shares the map
    assert_eq!(code(f.send(&who, &opaque, &newer, 2, json!([{ "text": "d" }]))), "control_ended");
    assert_eq!(f.got(), b"aaac");
}

#[test]
fn only_a_session_that_is_still_signed_in_can_press_a_key() {
    let mut f = fx();
    f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let caller = |token: bool, session: bool| CallerAuth {
        token_valid: token.then_some(true),
        session: session.then(|| auth::OperatorSessionRecord {
            id: "s1".into(), via: "token".into(), passkey_id: None, label: String::new(), created_at: String::new(), last_used_at: String::new(),
            renewed_at: String::new(), user_agent: String::new(), device_label: String::new(), tailscale_login: None, tailscale_name: None, revoked_at: None,
        }),
        session_token_hash: session.then(|| "h".to_string()),
        renew_set_cookie: None,
        session_revoked: false,
    };
    let from = |token, session, header| Operator::from(&caller(token, session), header).err().map_or("ok", |e| e.code);
    assert_eq!(from(false, false, true), "session_required");
    assert_eq!(from(true, false, true), "session_required", "a token alone is not enough");
    assert_eq!(from(true, true, false), "session_header_required", "a token doesn't replace the header");
    assert_eq!(from(false, true, true), "ok");

    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    f.sign_out(&who);
    assert!(!f.controlled(), "signing out ends control at once");
    assert_eq!(code(f.send(&who, &opaque, &control, 1, json!([{ "key": "enter" }]))), "auth_required");
    assert_eq!(f.take(&who, "claude", true).unwrap_err().code, "auth_required");
    // a session from before the token changed
    let stale = f.sign_in("s2");
    f.conn.execute("UPDATE operator_sessions SET op_token_hash = 'old' WHERE id = 's2'", []).unwrap();
    assert_eq!(f.take(&stale, "claude", false).unwrap_err().code, "auth_required");
    // the switch
    let who = f.sign_in("s3");
    let control = f.take(&who, "claude", false).unwrap();
    f.ws.config.terminal.control = false;
    assert_eq!(code(f.send(&who, &opaque, &control, 1, json!([{ "key": "enter" }]))), "control_off");
    assert_eq!(f.take(&who, "claude", false).unwrap_err().code, "control_off");
    assert_eq!(screen(&f.ws, &f.conn, &who, "claude", "").unwrap()["control_on"], false);
    sleep(ms(150));
    assert_eq!(f.got(), b"");
}

#[test]
fn control_blocks_typing_and_always_ends() {
    let mut f = fx();
    f.start("claude", RECORD);
    let (who, other) = (f.sign_in("s1"), f.sign_in("s2"));
    let started = boot_ms();
    assert!(f.can_type("claude"));
    let control = f.take(&who, "claude", false).unwrap();
    assert!(f.controlled() && !f.can_type("claude"));
    assert!(f.can_type("codex"), "only this peer");
    // another device must choose to take it, and the first one then ends
    assert_eq!(f.take(&other, "claude", false).unwrap_err().code, "other_device");
    let theirs = f.take(&other, "claude", true).unwrap();
    let opaque = f.pane("claude");
    assert_eq!(code(f.send(&who, &opaque, &control, 1, json!([{ "text": "x" }]))), "control_ended");
    let keep = |who: &Operator, id: &str| code(f.post(who, "control", json!({ "peer": "claude", "action": "keep", "control": id })));
    assert_eq!([keep(&who, &control), keep(&other, &theirs)], ["control_ended", "ok"]);
    // an old control can't end a newer one
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    assert!(f.controlled());
    // closing ends it at once, but still says that someone had control
    f.post(&other, "control", json!({ "peer": "claude", "action": "end", "control": theirs })).unwrap();
    assert!(!f.controlled() && f.can_type("claude"));
    assert!(operator_had_control_since(&f.conn, "claude", started).unwrap());
    assert!(!operator_had_control_since(&f.conn, "claude", boot_ms() + 1).unwrap());

    // not renewed: it ends by itself, and renewing can't bring it back
    let control = f.take(&who, "claude", false).unwrap();
    let tag = control_tag(&control);
    let row = |until: i64| serde_json::to_string(&Lease { tag: tag.clone(), session: "s1".into(), until, draft: None }).unwrap();
    f.set_row(&row(boot_ms() + 300));
    assert!(f.controlled());
    sleep(ms(350));
    assert!(!f.controlled() && f.can_type("claude"));
    assert_eq!(keep(&who, &control), "control_ended");
    assert_eq!(code(f.send(&who, &opaque, &control, 1, json!([{ "text": "x" }]))), "control_ended");
    // renewed, but no key for 2 minutes: each renewal is cut to that limit
    let control = f.take(&who, "claude", false).unwrap();
    controls().get_mut(&slot(&f.ws, "claude")).unwrap().last_key = boot_ms() - IDLE_MS + 300;
    assert_eq!(keep(&who, &control), "ok");
    sleep(ms(350));
    assert_eq!((keep(&who, &control), f.controlled()), ("control_ended", false));
    // rows that no control could have saved never block
    for bad in ["", "not json", "{}", "{\"tag\":\"a\"}", &row(boot_ms() + LEASE_MS + 5000), &row(i64::MAX), &row(i64::MIN)] {
        f.set_row(bad);
        assert!(!f.controlled() && f.can_type("claude"), "{bad}");
    }
    log_expired_controls(&f.ws, &f.conn);
    assert!(controls().get(&slot(&f.ws, "claude")).is_none());

    // it can't start while something is typing, and starts when that ends
    let typing = tmux::try_peer_input_lock(&f.ws, &f.conn, "claude").unwrap().unwrap();
    assert_eq!(f.take(&who, "claude", false).unwrap_err().code, "peerswarm_typing");
    assert!(!f.controlled());
    drop(typing);
    let control = f.take(&who, "claude", false).unwrap();
    assert_eq!(f.send(&who, &opaque, &control, 1, json!([{ "text": "ok" }])).unwrap()["result"], "sent", "their own control doesn't block them");
    assert_eq!(f.got_after(0, 2), b"ok");

    // it can't be read: no typing for now
    f.conn.execute_batch("ALTER TABLE schema_meta RENAME TO hidden").unwrap();
    assert!(operator_has_control(&f.conn, "claude").is_err() && !f.can_type("claude") && !f.can_type("codex"));
    f.conn.execute_batch("ALTER TABLE hidden RENAME TO schema_meta").unwrap();
    assert!(f.can_type("codex"));
}

/// Two coordinators: ending one control, or letting it expire, leaves the other alone.
#[test]
fn one_coordinators_control_never_ends_anothers() {
    let mut f = fx();
    f.start("claude", RECORD);
    f.start("codex", RECORD);
    let who = f.sign_in("s1");
    let (claude, codex) = (f.take(&who, "claude", false).unwrap(), f.take(&who, "codex", false).unwrap());
    let lease = |peer: &str| read_lease(&f.conn, peer).unwrap().unwrap();
    let entry = |peer: &str| controls().contains_key(&slot(&f.ws, peer));
    let codex_until = lease("codex").until;
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": claude })).unwrap();
    log_expired_controls(&f.ws, &f.conn);
    assert_eq!((f.controlled(), entry("claude"), entry("codex")), (false, false, true));
    assert!(operator_has_control(&f.conn, "codex").unwrap() && !f.can_type("codex") && f.can_type("claude"));
    assert_eq!((lease("codex").until, lease("codex").tag), (codex_until, control_tag(&codex)));

    // the other way round, with one that expires
    let claude = f.take(&who, "claude", false).unwrap();
    save_lease(&f.conn, "codex", &Lease { until: boot_ms() - 1, ..lease("codex") }).unwrap();
    log_expired_controls(&f.ws, &f.conn);
    assert_eq!((entry("claude"), entry("codex"), f.controlled()), (true, false, true));
    let send = |peer: &str, control: &str| code(f.post(&who, "keys", json!({ "peer": peer, "pane": f.pane(peer), "control": control, "seq": 1, "keys": [{ "key": "enter" }] })));
    assert_eq!([send("claude", &claude), send("codex", &codex), send("codex", &claude)], ["ok", "control_ended", "control_ended"]);
    assert_eq!(f.got_after(0, 1), [0x0d], "Enter is exactly 0d, and only claude's was pressed");
}

/// After a server restart, the page still has its control, but the server doesn't. Ending it then
/// can't free the lease, so the lease must expire by itself. An old control can't touch a newer lease.
#[test]
fn a_lease_without_its_control_expires_and_an_old_control_never_ends_a_newer_lease() {
    let mut f = fx();
    f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let body = |action: &str, control: &str| json!({ "peer": "claude", "action": action, "control": control });
    let lease = || read_lease(&f.conn, "claude").unwrap().unwrap();

    let control = f.take(&who, "claude", false).unwrap();
    let taken = Instant::now();
    controls().remove(&slot(&f.ws, "claude")).unwrap(); // a restart
    let until = lease().until;
    assert!(until <= boot_ms() + LEASE_MS);
    f.post(&who, "control", body("end", &control)).unwrap();
    assert_eq!(code(f.post(&who, "control", body("keep", &control))), "control_ended");
    assert_eq!(code(f.send(&who, &f.pane("claude"), &control, 1, json!([{ "key": "enter" }]))), "control_ended");
    assert!(f.controlled() && lease().until == until, "nothing made it longer");
    while !f.can_type("claude") {
        assert!(taken.elapsed() < ms(LEASE_MS as u64 + 1000), "the lease didn't expire by itself");
        sleep(ms(100));
    }
    println!("TERMINAL LEASE: without its control, it expired by itself after {} ms", taken.elapsed().as_millis());
    assert!(taken.elapsed() > ms(LEASE_MS as u64 - 1000));

    // this server still has the old control, but another server has saved a newer lease
    let old = f.take(&who, "claude", false).unwrap();
    let newer = Lease { tag: "newer".into(), session: "s1".into(), until: boot_ms() + LEASE_MS, draft: None };
    save_lease(&f.conn, "claude", &newer).unwrap();
    assert_eq!(code(f.post(&who, "control", body("keep", &old))), "control_ended");
    assert_eq!(code(f.send(&who, &f.pane("claude"), &old, 1, json!([{ "key": "enter" }]))), "control_ended");
    f.post(&who, "control", body("end", &old)).unwrap();
    log_expired_controls(&f.ws, &f.conn);
    assert_eq!((lease().tag.as_str(), lease().until, f.controlled()), ("newer", newer.until, true));
    sleep(ms(150));
    assert_eq!(f.got(), b"");
}

const CLAUDE_IDLE: &str = "────────────────────\n❯\u{a0}\n────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n";

#[test]
fn nothing_automatic_types_while_someone_has_control() {
    let mut f = fx();
    let pane = f.show("claude", CLAUDE_IDLE);
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    for force in [false, true] {
        let out = tmux::maybe_nudge_peer(&f.ws, &f.conn, "claude", Some("example nudge"), force).unwrap();
        assert_eq!((out.nudged, out.reason.as_str()), (false, tmux::OPERATOR_IN_CONTROL));
        assert!(crate::usage::probe_peer_usage(&f.ws, &f.conn, "claude", force).unwrap().is_none());
    }
    assert!(matches!(crate::usage::refresh_peer_budget(&f.ws, &f.conn, "claude").unwrap(), crate::usage::BudgetRefreshOutcome::OperatorInControl));
    let says = |e: anyhow::Error, why: &str| assert_eq!(e.to_string(), why);
    says(crate::accounts::recheck_accounts(&f.ws, &f.conn, Some("claude"), true).err().unwrap(), tmux::OPERATOR_IN_CONTROL);
    says(crate::accounts::switch_account(&f.ws, &f.conn, "claude", Some("x"), "test", false, false).err().unwrap(), tmux::INPUT_REFUSED);
    let e = tmux::restart_peers(&f.ws, &f.conn, Some("claude"), true, false, true, "test").err().unwrap();
    assert!(e.to_string().contains("was not restarted"), "{e}");
    assert!(find_pane(&f.ws, "claude").unwrap() == pane, "nothing was stopped");
    sleep(ms(200));
    assert_eq!(f.got(), b"");
    // normal work goes on afterwards
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    assert!(tmux::maybe_nudge_peer(&f.ws, &f.conn, "claude", Some("example nudge"), false).unwrap().nudged);
    assert!(f.got().starts_with(b"example nudge\r"));
}

#[test]
fn a_startup_line_waits_for_control_to_end_and_an_empty_prompt() {
    let mut f = fx();
    let pane = f.show("claude", CLAUDE_IDLE);
    let target = f.ws.tmux_target_for("claude");
    let process = tmux::started_process(&target);
    assert_eq!(process, Some((pane.pid, pane.start_ticks)));
    let who = f.sign_in("s1");
    let wait = |since: i64, process, limit: u64| tmux::wait_to_type_after_start(&f.ws, &f.conn, "claude", "claude", &target, since, process, ms(limit)).is_some();
    let tty = f.tmux(&["display-message", "-p", "-t", &pane.id, "#{pane_tty}"]);
    let draft = |text: &str| {
        std::fs::write(&tty, format!("\x1b[2;1H\x1b[2K❯\u{a0}{text}")).unwrap();
        sleep(ms(200));
    };
    // nobody has had control: it doesn't look at the screen or the process, as before
    draft("a draft");
    assert!(wait(boot_ms(), None, 0));
    let since = boot_ms();
    let control = f.take(&who, "claude", false).unwrap();
    assert!(!wait(since, process, 600), "they have control");
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    assert!(!wait(since, process, 600), "they left a draft");
    draft("");
    assert!(wait(since, process, 600));
    assert!(!wait(since, Some((pane.pid, pane.start_ticks + 1)), 60_000), "it was started again, so it stops at once");
    assert_eq!(f.got(), b"");
}

#[test]
fn crash_recovery_waits_for_control_to_end_and_types_once() {
    use std::os::unix::fs::PermissionsExt;
    let mut f = fx();
    let cli = f.path("fake-cli.sh");
    std::fs::write(f.path("screen"), CLAUDE_IDLE).unwrap();
    std::fs::write(f.path("keys"), "").unwrap();
    std::fs::write(&cli, format!("#!/bin/sh\ncd '{}'\ncat screen\n{RECORD}\n", f.tmp.path().display())).unwrap();
    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    let who = f.sign_in("s1");
    f.conn.execute("UPDATE peers SET desired_state = CASE id WHEN 'claude' THEN 'running' ELSE 'stopped' END", []).unwrap();
    f.scratch.track_session(f.ws.tmux_target_for("claude"));
    assert_eq!(tmux::check_and_recover_crashed_peers(&f.ws, &f.conn).unwrap(), ["claude"]);
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    sleep(ms(4000));
    assert_eq!(f.got(), b"", "nothing is typed while they have control");
    assert_eq!(f.send(&who, &opaque, &control, 1, json!([{ "key": "up" }])).unwrap()["result"], "sent");
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    sleep(ms(6000));
    let got = String::from_utf8(f.got()).unwrap();
    assert!(got.starts_with("\x1b[APeerSwarm watchdog auto-restarted"), "{got:?}");
    assert_eq!((got.matches("PeerSwarm watchdog auto-restarted").count(), got.matches('\r').count()), (1, 1), "{got:?}");
}

/// A menu that shows its choice and writes down each key. `mode` changes what it does. It reads with
/// `dd`, because bash's own `read -N` turns the Enter byte into a new line.
const MENU: &str = r#"stty raw -echo; pick=1
byte() { b=$(dd bs=1 count=1 2>/dev/null; printf x); b=${b%x}; printf '%s' "$b" >> keys; }
draw() { printf '\033[2J\033[HPick one:\r\n'; for i in 1 2 3; do if [ $i = $pick ]; then printf '> %s. choice\r\n' $i; else printf '  %s. choice\r\n' $i; fi; done; }
draw
while byte; do
  k=$b
  if [ "$k" = $'\033' ]; then byte; k=$k$b; byte; k=$k$b; fi
  case "$k" in
    $'\033[B') case "$(cat mode)" in ignore) ;; other) printf '\033[2J\033[HDelete everything?\r\n> 1. Yes\r\n' ;; *) pick=$((pick+1)); draw ;; esac ;;
    $'\r') printf '\033[2J\033[HChose %s\r\n' "$pick" ;;
    '') exit ;;
  esac
done"#;

fn menu_offers(now: &Screen) -> Vec<Offer> {
    let menu = |pick: usize| -> Vec<String> {
        std::iter::once("Pick one:".to_string()).chain((1..=3).map(|i| format!("{} {i}. choice", if i == pick { ">" } else { " " }))).collect()
    };
    let shows = |want: Vec<String>| Box::new(move |s: &Screen| s.rows[..want.len()] == want[..] && s.rows[want.len()..].iter().all(String::is_empty)) as Matches;
    if !shows(menu(1))(now) {
        return Vec::new();
    }
    vec![Offer {
        id: "choose-2".into(),
        label: "2. choice".into(),
        steps: vec![(StepAction::Key(StepKey::Down), shows(menu(2))), (StepAction::Key(StepKey::Enter), shows(vec!["Chose 2".into()]))],
    }]
}

fn menu(mode: &str) -> (Fx, Operator, String, String, Value) {
    let mut f = fx();
    TEST_OFFERS.with(|o| o.set(Some(menu_offers)));
    std::fs::write(f.path("menu.sh"), MENU).unwrap();
    std::fs::write(f.path("mode"), mode).unwrap();
    f.start("claude", "exec bash menu.sh");
    let who = f.sign_in("s1");
    let v = screen(&f.ws, &f.conn, &who, "claude", "").unwrap();
    assert_eq!(v["options"], json!([{ "id": "choose-2", "label": "2. choice" }]));
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    (f, who, control, opaque, v["hash"].clone())
}

#[test]
fn a_picked_option_stops_if_the_screen_is_not_the_one_expected() {
    for (mode, result, sent, keys) in [
        ("works", "done", json!(["Down", "Enter"]), &b"\x1b[B\r"[..]),
        ("ignore", "stopped", json!(["Down"]), b"\x1b[B"),
        ("other", "stopped", json!(["Down"]), b"\x1b[B"),
    ] {
        let (f, who, control, opaque, hash) = menu(mode);
        let body = |seq: u64| json!({ "peer": "claude", "pane": opaque, "control": control, "seq": seq, "option": "choose-2", "hash": hash });
        let v = f.post(&who, "option", body(1)).unwrap();
        assert_eq!((&v["result"], &v["sent"], &v["steps"]), (&json!(result), &sent, &json!(2)), "{mode}");
        assert_eq!(code(f.post(&who, "option", body(1))), "repeated", "{mode}");
        if mode == "other" {
            assert_eq!(code(f.post(&who, "option", body(2))), "screen_changed");
        }
        sleep(ms(300));
        assert_eq!(f.got(), keys, "{mode}");
        TEST_OFFERS.with(|o| o.set(None));
    }
}

#[test]
fn a_picked_option_needs_the_exact_screen_they_saw() {
    let (f, who, control, opaque, hash) = menu("works");
    let pick = |seq: u64, option: &str, hash: &Value| {
        code(f.post(&who, "option", json!({ "peer": "claude", "pane": opaque, "control": control, "seq": seq, "option": option, "hash": hash })))
    };
    assert_eq!(pick(1, "made-up", &hash), "screen_changed");
    // only the cursor moves: the option is still offered, but they saw another screen
    let tty = f.tmux(&["display-message", "-p", "-t", "t-claude", "#{pane_tty}"]);
    std::fs::write(&tty, "\x1b[1C").unwrap();
    sleep(ms(200));
    let v = screen(&f.ws, &f.conn, &who, "claude", "").unwrap();
    assert!(v["options"].as_array().unwrap().len() == 1 && v["hash"] != hash);
    assert_eq!(pick(2, "choose-2", &hash), "screen_changed");
    sleep(ms(200));
    assert_eq!(f.got(), b"");
    // the product offers nothing until #153's file is here
    TEST_OFFERS.with(|o| o.set(None));
    assert_eq!(screen(&f.ws, &f.conn, &who, "claude", "").unwrap()["options"], json!([]));
    assert_eq!(pick(3, "choose-2", &v["hash"]), "screen_changed");
    assert_eq!(f.got(), b"");
}

#[test]
fn agys_usage_escape_uses_the_right_rows() {
    let mut f = fx();
    let rule = "─".repeat(80);
    let pane = f.show("agy", &format!("  Text\n{rule}\n>\n{rule}\n└ Models & Quota\n\n  ↑/↓ Scroll · pgup/pgdown Page · esc Close\nGemini 4 Neon"));
    let rows = look(&pane, "agy").unwrap().unwrap().screen.rows;
    let at = |text: &str| rows.iter().position(|r| r == text || r.ends_with(text)).unwrap();
    let (heading, keys, prompt) = (at("Models & Quota"), at("esc Close"), at(">"));
    assert_eq!((heading, keys, prompt), (4, 6, 2), "from 0, like Screen::rows");
    let run = |heading, keys, prompt| run_step(&pane, StepAction::CloseAgyUsage { heading, keys, prompt }, 50);
    for (h, k, p) in [(3, 6, 2), (5, 6, 2), (4, 5, 2), (4, 7, 2), (4, 6, 1), (4, 6, 3), (4, 6, 50), (50, 6, 2), (4, usize::MAX, 2)] {
        assert!(matches!(run(h, k, p), Pressed::Refused(_)), "{h} {k} {p}");
    }
    sleep(ms(200));
    assert_eq!(f.got(), b"");
    assert!(matches!(run(heading, keys, prompt), Pressed::Sent));
    sleep(ms(200));
    assert_eq!(f.got(), b"\x1b");
}

fn any_file_has(dir: &Path, text: &[u8]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|e| {
        let path = e.unwrap().path();
        if path.is_dir() { any_file_has(&path, text) } else { std::fs::read(&path).is_ok_and(|b| b.windows(text.len()).any(|w| w == text)) }
    })
}

#[test]
fn nothing_typed_or_shown_is_saved_or_logged() {
    let mut f = fx();
    f.show("claude", "SHOWN-S3CRET\n");
    let who = f.sign_in("s1");
    assert!(screen(&f.ws, &f.conn, &who, "claude", "").unwrap()["ansi"].as_str().unwrap().contains("SHOWN-S3CRET"));
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    f.send(&who, &opaque, &control, 1, json!([{ "text": "TYPED-S3CRET" }, { "key": "pagedown", "alt": true }])).unwrap();
    f.send(&who, &opaque, &control, 2, json!([{ "text": "TYPED-S3CRET\n" }])).unwrap_err();
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    assert!(f.got_after(0, 12).starts_with(b"TYPED-S3CRET"));
    for text in ["TYPED-S3CRET", "SHOWN-S3CRET", "pagedown", "NPage", &control] {
        assert!(!any_file_has(&f.ws.state_dir, text.as_bytes()), "{text} was saved");
    }
    let events: Vec<(String, String, String)> = f
        .conn
        .prepare("SELECT kind, summary, COALESCE(details_json, '') FROM events WHERE kind LIKE 'terminal.%' ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect();
    let kinds: Vec<&str> = events.iter().map(|e| e.0.as_str()).collect();
    assert_eq!(kinds, ["terminal.control_start", "terminal.control_end"]);
    assert_eq!(serde_json::from_str::<Value>(&events[1].2).unwrap(), json!({ "peer_id": "claude", "result": "closed", "key_actions": 2, "options": [] }));
}

/// A fake CLI with a prompt. It shows what has been typed, and writes down each line that Enter sends.
const PROMPT_CLI: &str = r#"stty raw -echo; text=
draw() {
  case "$1" in
    claude) printf '\033[2J\033[HExample project\r\n────────────────────\r\n❯\302\240%s\r\n────────────────────\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)' "$text" ;;
    codex) printf '\033[2J\033[H› %s\r\n\r\n  example model · Context 80%% left' "$text" ;;
  esac
}
draw "$1"
while b=$(dd bs=4096 count=1 2>/dev/null; printf x); b=${b%x}; [ -n "$b" ]; do
  printf '%s' "$b" >> keys
  while [ -n "$b" ]; do
    case "$b" in
      *$'\r'*) printf '%s%s\n' "$text" "${b%%$'\r'*}" >> sent; text=; b=${b#*$'\r'} ;;
      *) text=$text$b; b= ;;
    esac
  done
  draw "$1"
done"#;

impl Fx {
    fn start_prompt(&mut self, peer: &str) -> LivePane {
        std::fs::write(self.path("prompt.sh"), PROMPT_CLI).unwrap();
        std::fs::write(self.path("sent"), "").unwrap();
        self.start(peer, &format!("exec bash prompt.sh {peer}"))
    }
    fn sent(&self) -> String {
        sleep(ms(300));
        std::fs::read_to_string(self.path("sent")).unwrap()
    }
    fn shows(&self, peer: &str, text: &str) -> bool {
        sleep(ms(300));
        tmux::capture_pane(&self.ws.tmux_target_for(peer), 0).unwrap().contains(text)
    }
    fn nudge(&self, peer: &str, force: bool) -> (bool, String) {
        let out = tmux::maybe_nudge_peer(&self.ws, &self.conn, peer, Some("example nudge"), force).unwrap();
        (out.nudged, out.reason)
    }
}

/// Someone types half a message and taps Done. A normal nudge must not add to it and press Enter. Before the
/// fix, it did that in claude and codex. (agy's draft never looked idle.)
#[test]
fn a_normal_nudge_never_sends_a_draft_they_left() {
    for peer in ["claude", "codex"] {
        let mut f = fx();
        f.start_prompt(peer);
        let who = f.sign_in("s1");
        let control = f.take(&who, peer, false).unwrap();
        let pane = f.pane(peer);
        let typed = json!({ "peer": peer, "pane": pane, "control": control, "seq": 1, "keys": [{ "text": "half a message" }] });
        assert_eq!(f.post(&who, "keys", typed).unwrap()["result"], "sent");
        f.post(&who, "control", json!({ "peer": peer, "action": "end", "control": control })).unwrap();
        assert!(f.shows(peer, "half a message"));
        let (nudged, reason) = f.nudge(peer, false);
        println!("DRAFT {peer}: nudged={nudged} reason={reason:?} sent={:?}", f.sent());
        assert_eq!((nudged, f.sent().as_str()), (false, ""), "{peer}: {reason}");
        assert!(f.shows(peer, "half a message") && !f.shows(peer, "example nudge"), "{peer}");
    }
}

impl Fx {
    fn draft(&self, peer: &str) -> Option<Draft> {
        read_draft(&self.conn, peer).unwrap()
    }
    /// Change the saved draft's time, and nothing else in the row.
    fn set_draft_until(&self, peer: &str, until: i64) {
        let mut row = read_row(&self.conn, peer).unwrap().unwrap();
        row.draft.as_mut().expect("a saved draft").until = until;
        save_lease(&self.conn, peer, &row).unwrap();
    }
}

/// What saves the draft time, and what clears it: only plain Enter after the last text, once it's surely sent.
#[test]
fn only_a_confirmed_enter_after_the_text_clears_a_draft() {
    let mut f = fx();
    let pane = f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    let opaque = f.pane("claude");
    let seq = std::cell::Cell::new(0);
    let send = |keys: Value| {
        seq.set(seq.get() + 1);
        f.send(&who, &opaque, &control, seq.get(), keys)
    };
    let has_draft = || f.draft("claude").is_some();
    let k = |key: &str, ctrl: bool, alt: bool| json!({ "key": key, "ctrl": ctrl, "alt": alt });
    send(json!([{ "key": "up" }, { "key": "enter" }])).unwrap();
    assert!(!has_draft(), "only text saves one");

    // it's saved before tmux is told to send the text, with a time and the process, and never the text
    let (ws, seen) = (f.ws.clone(), std::rc::Rc::new(std::cell::RefCell::new(String::new())));
    let into = seen.clone();
    TEST_BEFORE_PRESS.with(|t| *t.borrow_mut() = Some(Box::new(move || {
        *into.borrow_mut() = db::get_meta(&db::open_db(&ws.db_path).unwrap(), &lease_key("claude")).unwrap_or_default();
    })));
    let before = boot_ms();
    send(json!([{ "text": "PRIVATE" }])).unwrap();
    TEST_BEFORE_PRESS.with(|t| *t.borrow_mut() = None);
    let saved: Value = serde_json::from_str(&seen.borrow()).unwrap();
    let until = saved["draft"]["until"].as_i64().unwrap();
    assert!((before + DRAFT_MS..=boot_ms() + DRAFT_MS).contains(&until), "10 minutes after the text");
    assert_eq!(saved["draft"], json!({ "until": until, "pane": pane.id, "pid": pane.pid, "start_ticks": pane.start_ticks }));
    assert!(!seen.borrow().contains("PRIVATE"));

    // other keys never clear it. Newer text makes it last longer
    for key in [k("backspace", false, false), k("escape", false, false), k("c", true, false), k("enter", false, true), k("m", true, false), k("j", true, false), k("u", true, false)] {
        send(json!([key])).unwrap();
        assert!(has_draft(), "{key}");
    }
    assert_eq!(f.draft("claude").unwrap().until, until);
    sleep(ms(20));
    send(json!([{ "text": "more" }])).unwrap();
    assert!(f.draft("claude").unwrap().until > until);
    // plain Enter before the last text doesn't, and after it does, in one request or two
    send(json!([{ "key": "enter" }, { "text": "next" }])).unwrap();
    assert!(has_draft());
    send(json!([{ "key": "enter" }])).unwrap();
    assert!(!has_draft());
    send(json!([{ "text": "a" }, { "key": "enter" }])).unwrap();
    assert!(!has_draft());
    send(json!([{ "text": "a" }, { "key": "enter" }, { "text": "b" }])).unwrap();
    assert!(has_draft());

    // an Enter or text whose result isn't known, and one that was refused
    TEST_LOSE_RESULT.with(|t| t.set(true));
    assert_eq!(send(json!([{ "key": "enter" }])).unwrap()["result"], "unknown");
    assert!(has_draft());
    TEST_LOSE_RESULT.with(|t| t.set(false));
    send(json!([{ "key": "enter" }])).unwrap();
    assert!(!has_draft());
    TEST_LOSE_RESULT.with(|t| t.set(true));
    assert_eq!(send(json!([{ "text": "c" }, { "key": "enter" }])).unwrap()["result"], "unknown");
    TEST_LOSE_RESULT.with(|t| t.set(false));
    assert!(has_draft());
    f.tmux(&["copy-mode", "-t", &pane.id]);
    assert_eq!(code(send(json!([{ "key": "enter" }]))), "copy_mode");
    assert!(has_draft());
    f.tmux(&["send-keys", "-X", "-t", &pane.id, "cancel"]);
    send(json!([{ "key": "enter" }])).unwrap();
    f.tmux(&["copy-mode", "-t", &pane.id]);
    assert_eq!(code(send(json!([{ "text": "d" }]))), "copy_mode");
    assert!(has_draft(), "a failed send keeps it");

    // if it can't be saved, the text isn't sent
    f.tmux(&["send-keys", "-X", "-t", &pane.id, "cancel"]);
    sleep(ms(100));
    let got = f.got().len();
    f.conn.execute_batch("CREATE TRIGGER no_draft BEFORE INSERT ON schema_meta WHEN NEW.value LIKE '%\"draft\"%' BEGIN SELECT RAISE(ABORT, 'test'); END;").unwrap();
    f.conn.execute("UPDATE schema_meta SET value = json_remove(value, '$.draft') WHERE key = ?1", params![lease_key("claude")]).unwrap();
    assert_eq!(code(send(json!([{ "text": "e" }]))), "internal_error");
    sleep(ms(150));
    assert_eq!(f.got().len(), got);
}

/// A draft outlives Done, the lease and a server restart, but not a new process, 10 minutes or a bad time.
#[test]
fn normal_nudges_wait_for_a_draft_and_then_work_again() {
    for peer in ["claude", "codex"] {
        let mut f = fx();
        let pane = f.start_prompt(peer);
        let other = if peer == "claude" { "codex" } else { "claude" };
        let who = f.sign_in("s1");
        let keys = |control: &str, seq: u64, keys: Value| f.post(&who, "keys", json!({ "peer": peer, "pane": f.pane(peer), "control": control, "seq": seq, "keys": keys })).unwrap();
        let shown = || screen(&f.ws, &f.conn, &who, peer, "").unwrap()["unsent_text"].as_bool().unwrap();
        let waits = || f.nudge(peer, false) == (false, tmux::UNSENT_TEXT.to_string());

        // Done
        let control = f.take(&who, peer, false).unwrap();
        keys(&control, 1, json!([{ "text": "half" }]));
        assert_eq!(f.nudge(peer, false).1, tmux::OPERATOR_IN_CONTROL, "their control comes first");
        f.post(&who, "control", json!({ "peer": peer, "action": "end", "control": control })).unwrap();
        assert!(waits() && shown());
        assert!(!may_have_unsent_text(&f.ws, &f.conn, other).unwrap(), "only this coordinator");

        // they can take control again, and a restart or a lost connection changes nothing
        let until = f.draft(peer).unwrap().until;
        let control = f.take(&who, peer, false).unwrap();
        assert_eq!(f.draft(peer).unwrap().until, until, "taking control keeps it");
        controls().remove(&slot(&f.ws, peer)).unwrap(); // a server restart, or a connection that never comes back
        let lease = read_row(&f.conn, peer).unwrap().unwrap();
        save_lease(&f.conn, peer, &Lease { until: boot_ms() - 1, ..lease }).unwrap(); // and the lease runs out
        assert_eq!(code(f.post(&who, "control", json!({ "peer": peer, "action": "keep", "control": control }))), "control_ended");
        assert!(!operator_has_control(&f.conn, peer).unwrap() && waits() && shown());
        assert_eq!(f.sent(), "", "{peer}: nothing was sent");

        // times that no draft could have, and a row that can't be read
        for bad in [i64::MAX, i64::MIN, -1, boot_ms() + DRAFT_MS + 60_000] {
            f.set_draft_until(peer, bad);
            assert!(!may_have_unsent_text(&f.ws, &f.conn, peer).unwrap() && !shown(), "{bad}");
        }
        f.set_draft_until(peer, until);
        assert!(waits());
        f.conn.execute_batch("ALTER TABLE schema_meta RENAME TO hidden").unwrap();
        assert!(may_have_unsent_text(&f.ws, &f.conn, peer).is_err(), "wait this time");
        f.conn.execute_batch("ALTER TABLE hidden RENAME TO schema_meta").unwrap();

        // Enter sends it, and nudges work again at once
        let control = f.take(&who, peer, false).unwrap();
        keys(&control, 1, json!([{ "key": "enter" }]));
        f.post(&who, "control", json!({ "peer": peer, "action": "end", "control": control })).unwrap();
        assert_eq!(f.sent(), "half\n");
        assert!(!shown());
        assert_eq!(f.nudge(peer, false), (true, "sent tmux idle nudge".to_string()));
        assert_eq!(f.sent(), "half\nexample nudge\n");

        // after 10 minutes, a nudge can still send Claude's draft, as before this change (a known limit)
        f.conn.execute("UPDATE peers SET last_nudge_at = NULL", []).unwrap();
        let control = f.take(&who, peer, false).unwrap();
        keys(&control, 1, json!([{ "text": "old" }]));
        f.post(&who, "control", json!({ "peer": peer, "action": "end", "control": control })).unwrap();
        assert!(waits());
        f.set_draft_until(peer, boot_ms() + 300);
        assert!(waits());
        sleep(ms(350));
        assert!(!shown());
        let (nudged, reason) = f.nudge(peer, false);
        println!("DRAFT LIMIT {peer}: after it expired: nudged={nudged} reason={reason:?} last sent={:?}", f.sent().lines().last());
        if peer == "claude" {
            assert!(nudged && f.sent().ends_with("\noldexample nudge\n"), "{reason}");
        } else { // item #149's nudge check sees a codex draft, so it's still not sent
            assert!(!nudged && reason != tmux::UNSENT_TEXT && !f.sent().contains("old"), "{reason}");
        }

        // a new process doesn't have the old draft, even in the same pane
        f.conn.execute("UPDATE peers SET last_nudge_at = NULL", []).unwrap();
        let control = f.take(&who, peer, false).unwrap();
        keys(&control, 1, json!([{ "text": "gone" }]));
        f.post(&who, "control", json!({ "peer": peer, "action": "end", "control": control })).unwrap();
        assert!(waits());
        f.tmux(&["respawn-pane", "-k", "-t", &pane.id, &format!("cd '{}'; exec bash prompt.sh {peer}", f.tmp.path().display())]);
        sleep(ms(600));
        let new = find_pane(&f.ws, peer).unwrap();
        assert!(new.id == pane.id && new.pid != pane.pid && f.draft(peer).is_some() && !shown());
        assert_eq!(f.nudge(peer, false), (true, "sent tmux idle nudge".to_string()));
        assert!(f.sent().ends_with("\nexample nudge\n"), "{peer}: {:?}", f.sent());
    }
}

/// Forced nudges, usage checks and Refresh work as before, and neither of the last two types anything.
#[test]
fn a_draft_changes_only_normal_nudges() {
    let mut f = fx();
    f.start_prompt("claude");
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    f.send(&who, &f.pane("claude"), &control, 1, json!([{ "text": "half" }])).unwrap();
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    assert!(f.can_type("claude"), "the input lock itself doesn't wait");
    assert!(crate::usage::probe_peer_usage(&f.ws, &f.conn, "claude", false).unwrap().is_none());
    assert!(matches!(crate::usage::refresh_peer_budget(&f.ws, &f.conn, "claude").unwrap(), crate::usage::BudgetRefreshOutcome::Busy));
    assert_eq!((f.sent().as_str(), f.got().as_slice()), ("", &b"half"[..]));
    assert!(f.nudge("claude", true).0);
    assert!(f.sent().starts_with("halfexample nudge\n"));
}

fn nudge_offers(now: &Screen) -> Vec<Offer> {
    menu_offers(now).into_iter().map(|o| Offer { id: NUDGE_OPTION.into(), ..o }).collect()
}

#[test]
fn only_the_nudge_options_enter_clears_a_draft() {
    for (offers, id, mode, result, cleared) in [
        (menu_offers as fn(&Screen) -> Vec<Offer>, "choose-2", "works", "done", false),
        (nudge_offers, NUDGE_OPTION, "works", "done", true),
        (nudge_offers, NUDGE_OPTION, "ignore", "stopped", false),
    ] {
        let (f, who, control, opaque, _) = menu(mode);
        TEST_OFFERS.with(|o| o.set(Some(offers)));
        f.send(&who, &opaque, &control, 1, json!([{ "text": "x" }])).unwrap(); // the fake menu ignores it
        sleep(ms(200));
        let hash = screen(&f.ws, &f.conn, &who, "claude", "").unwrap()["hash"].clone();
        let v = f.post(&who, "option", json!({ "peer": "claude", "pane": opaque, "control": control, "seq": 2, "option": id, "hash": hash })).unwrap();
        assert_eq!((v["result"].as_str(), f.draft("claude").is_none()), (Some(result), cleared), "{id} {mode}");
        TEST_OFFERS.with(|o| o.set(None));
    }
}

#[test]
fn control_is_on_unless_the_config_turns_it_off() {
    let parse = |text: &str| toml::from_str::<crate::config::Config>(&format!("[project]\nname = \"t\"\nmaster = \"codex\"\n{text}")).unwrap().terminal.control;
    assert_eq!([parse(""), parse("[terminal]\n"), parse("[terminal]\ncontrol = true\n"), parse("[terminal]\ncontrol = false\n")], [true, true, true, false]);
    assert!(include_str!("../peerswarm.example.toml").contains("\n[terminal]\n") && toml::from_str::<crate::config::Config>(include_str!("../peerswarm.example.toml")).unwrap().terminal.control);
}

/// Each reason has its own message. A failed read refuses only that one attempt, and a database that
/// another process is writing to doesn't stop typing.
#[test]
fn a_held_lock_control_and_a_failed_read_each_say_so() {
    let mut f = fx();
    f.start_prompt("claude");
    let lock = |f: &Fx| tmux::peer_input_lock_or_why(&f.ws, &f.conn, "claude").unwrap().err();
    let held = tmux::try_raw_peer_input_lock(&f.ws, "claude").unwrap().unwrap();
    for force in [false, true] {
        assert_eq!((lock(&f), f.nudge("claude", force)), (Some(tmux::INPUT_BUSY), (false, tmux::INPUT_BUSY.into())));
    }
    drop(held);

    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    assert_eq!((lock(&f), f.nudge("claude", true).1.as_str()), (Some(tmux::OPERATOR_IN_CONTROL), tmux::OPERATOR_IN_CONTROL));
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();

    f.conn.execute_batch("ALTER TABLE schema_meta RENAME TO hidden").unwrap();
    for force in [false, true] {
        assert_eq!((lock(&f), f.nudge("claude", force)), (Some(tmux::CONTROL_UNREADABLE), (false, tmux::CONTROL_UNREADABLE.into())));
    }
    f.conn.execute_batch("ALTER TABLE hidden RENAME TO schema_meta").unwrap();
    assert_eq!((lock(&f), f.sent().as_str()), (None, ""), "only those attempts, and nothing was typed");

    let writer = db::open_db(&f.ws.db_path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE; INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('test', 'x');").unwrap();
    let started = Instant::now();
    assert_eq!(lock(&f), None);
    assert!(!may_have_unsent_text(&f.ws, &f.conn, "claude").unwrap() && started.elapsed() < ms(1000), "a writer doesn't hold up the check");
    writer.execute_batch("ROLLBACK").unwrap();
    assert!(f.nudge("claude", false).0);
    assert_eq!(f.sent(), "example nudge\n");
}

/// A fake CLI that draws whole screens: `s0`, `s1` and so on for its menu, then `after`. It writes down each key.
/// With a `surprise` file, Down shows that screen instead. With an `escape` file, one Escape byte is a key.
const DRAWN_CLI: &str = r#"stty raw -echo; at=$1
byte() { b=$(dd bs=1 count=1 2>/dev/null; printf x); b=${b%x}; printf '%s' "$b" >> keys; }
show() { printf '\033[2J\033[H'; cat "$1"; }
show "s$at"
while byte; do
  k=$b
  if [ "$k" = $'\033' ] && [ ! -e escape ]; then byte; k=$k$b; byte; k=$k$b; fi
  case "$k" in
    $'\033[B') if [ -e surprise ]; then show surprise; else at=$((at+1)); show "s$at"; fi ;;
    $'\033[A') at=$((at-1)); show "s$at" ;;
    $'\r'|$'\033') show after ;;
    '') exit ;;
  esac
done"#;

/// The real `known_options`, picked through the real request, for a fake CLI.
#[test]
fn every_real_option_works_through_the_terminal() {
    use crate::situations::tests as example;
    let blank = |cli: &str| example::draft(cli, 50, &[String::new()], &[]);
    let pick = |cli: &str, screens: &[(&str, Screen)], start: usize, flag: &str, id: &str, text_first: bool| {
        let mut f = fx();
        for (name, s) in screens {
            std::fs::write(f.path(name), format!("{}\x1b[{};{}H", s.rows.join("\r\n"), s.cursor_y + 1, s.cursor_x + 1)).unwrap();
        }
        if !flag.is_empty() {
            std::fs::write(f.path(flag), &std::fs::read(f.path("surprise-screen")).unwrap_or_default()).unwrap();
        }
        std::fs::write(f.path("drawn.sh"), DRAWN_CLI).unwrap();
        f.start(cli, &format!("exec bash drawn.sh {start}"));
        let who = f.sign_in("s1");
        let control = f.take(&who, cli, false).unwrap();
        let pane = f.pane(cli);
        let mut seq = 0;
        if text_first {
            seq += 1;
            f.post(&who, "keys", json!({ "peer": cli, "pane": pane, "control": control, "seq": seq, "keys": [{ "text": "x" }] })).unwrap();
            assert!(f.draft(cli).is_some());
            sleep(ms(300));
        }
        let v = screen(&f.ws, &f.conn, &who, cli, "").unwrap();
        let offered: Vec<String> = v["options"].as_array().unwrap().iter().map(|o| o["id"].as_str().unwrap().to_string()).collect();
        assert!(offered.iter().any(|o| o == id), "{cli}: {id} is not one of {offered:?}");
        let body = json!({ "peer": cli, "pane": pane, "control": control, "seq": seq + 1, "option": id, "hash": v["hash"] });
        let r = f.post(&who, "option", body).unwrap_or_else(|e| panic!("{cli} {id}: {}", e.message));
        sleep(ms(200));
        println!("REAL OPTION {cli} {id} {flag}: {} keys={:02x?}", r, f.got());
        (r["result"].as_str().unwrap().to_string(), r["sent"].clone(), f.got(), f.draft(cli).is_some())
    };
    let labels = ["Keep the first", "Use the second", "Stop here"];
    for cli in ["claude", "codex"] {
        let menu = |at| example::screen(50, &example::menu(cli, &labels, at));
        let menus = || [("s0", menu(0)), ("s1", menu(1)), ("s2", menu(2)), ("after", blank(cli))];
        assert_eq!(pick(cli, &menus(), 0, "", "menu-2", false), ("done".into(), json!(["Down", "Enter"]), b"\x1b[B\r".to_vec(), false));
        assert_eq!(pick(cli, &menus(), 2, "", "menu-1", false), ("done".into(), json!(["Up", "Up", "Enter"]), b"\x1b[A\x1b[A\r".to_vec(), false));
        // Down shows another question: nothing more is sent
        let mut screens = menus().to_vec();
        screens.push(("surprise-screen", example::screen(50, &example::menu(cli, &["Yes", "No"], 0))));
        assert_eq!(pick(cli, &screens, 0, "surprise", "menu-2", false), ("stopped".into(), json!(["Down"]), b"\x1b[B".to_vec(), false));
    }
    for cli in ["claude", "codex", "agy"] {
        let nudge = example::wrap(&tmux::default_nudge_text(cli, 3), 76);
        let screens = [("s0", example::draft(cli, 50, &nudge, &[])), ("after", blank(cli))];
        assert_eq!(pick(cli, &screens, 0, "", NUDGE_OPTION, true), ("done".into(), json!(["Enter"]), b"x\r".to_vec(), false), "{cli}");
    }
    let screens = [("s0", example::screen(50, &example::usage_panel(30))), ("after", blank("agy"))];
    assert_eq!(pick("agy", &screens, 0, "escape", "agy-close-usage", false), ("done".into(), json!(["Escape"]), b"\x1b".to_vec(), false));
}

/// Each summary pass tries the input lock for a moment. This does it over and over, with the real code.
/// Every key still arrives once, in order.
#[test]
fn typing_works_while_screen_checks_try_the_lock() {
    let mut f = fx();
    f.start("claude", RECORD);
    let who = f.sign_in("s1");
    let control = f.take(&who, "claude", false).unwrap();
    let pane = f.pane("claude");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (stopped, ws) = (stop.clone(), f.ws.clone());
    let checks = std::thread::spawn(move || {
        let (conn, mut watcher, mut n) = (db::open_workspace_db(&ws).unwrap(), crate::situations::Watcher::default(), 0);
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            watcher.look(&ws, &conn);
            n += 1;
        }
        n
    });
    let text: String = ('a'..='z').chain('0'..='9').collect();
    for (i, c) in text.chars().enumerate() {
        let r = f.send(&who, &pane, &control, i as u64 + 1, json!([{ "text": c.to_string() }]));
        assert_eq!(r.unwrap()["result"], "sent", "{c}");
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    println!("TERMINAL LOCK: {} checks while typing", checks.join().unwrap());
    assert_eq!(f.got_after(0, text.len()), text.as_bytes());

    // Something else has it too long: nothing is sent, and the next request works
    let held = tmux::try_raw_peer_input_lock(&f.ws, "claude").unwrap().unwrap();
    let n = text.len() as u64;
    assert_eq!(code(f.send(&who, &pane, &control, n + 1, json!([{ "text": "X" }]))), "peerswarm_typing");
    drop(held);
    assert_eq!(f.send(&who, &pane, &control, n + 2, json!([{ "text": "Y" }])).unwrap()["result"], "sent");
    assert_eq!(f.got_after(text.len(), 1), b"Y");
}

/// The same three steps as the collector's automatic usage checks: due, ready, then check.
#[test]
fn automatic_usage_checks_wait_for_control_to_end() {
    let mut f = fx();
    f.start_prompt("claude");
    let who = f.sign_in("s1");
    let check = || {
        assert!(crate::usage::peer_usage_probe_due(&f.ws, &f.conn, "claude", chrono::Utc::now()));
        assert!(crate::usage::peer_ready_for_usage_probe(&f.ws, &f.conn, "claude").unwrap());
        crate::usage::probe_peer_usage(&f.ws, &f.conn, "claude", false).unwrap()
    };
    let control = f.take(&who, "claude", false).unwrap();
    assert!(check().is_none());
    assert!(matches!(crate::usage::refresh_peer_budget(&f.ws, &f.conn, "claude").unwrap(), crate::usage::BudgetRefreshOutcome::OperatorInControl));
    assert_eq!(f.got(), b"", "nothing is typed while they have control");
    f.post(&who, "control", json!({ "peer": "claude", "action": "end", "control": control })).unwrap();
    check();
    assert_eq!(f.sent(), "/usage\n", "it runs again afterwards");
}

#[test]
fn managed_pane_tags_disambiguate_and_fail_closed_when_coord_pane_closes() {
    let mut f = fx();
    let pane = f.start("claude", RECORD);
    let target = f.ws.tmux_target_for("claude");
    let scoped = tmux::scoped_target_tag(&f.ws, &target);
    let sess_id = f.tmux(&["display-message", "-p", "-t", &pane.id, "#{session_id}"]);
    f.tmux(&["set-option", "-p", "-t", &pane.id, "@peerswarm_target", &scoped]);
    f.tmux(&["set-option", "-t", &sess_id, "@peerswarm_managed_target", &scoped]);
    // Extra selected user window in the managed session still resolves ONLY the tagged coordinator pane.
    let extra_win = f.tmux(&["new-window", "-P", "-F", "#{window_id}", "-t", &sess_id, "-n", "extra", "sleep 60"]);
    f.tmux(&["select-window", "-t", &extra_win]);
    assert_eq!(find_pane(&f.ws, "claude").unwrap().id, pane.id);
    // Once the tagged coordinator pane closes, the remaining untagged user window must NOT be exposed.
    f.tmux(&["kill-pane", "-t", &pane.id]);
    assert_eq!(find_pane(&f.ws, "claude").err().unwrap().code, "no_pane");
}

#[test]
fn r3_i3_renamed_or_moved_pane_refuses_look_press_and_agy_escape() {
    // 1. Sessions layout: rename session after resolving LivePane -> look, press, and CloseAgyUsage refuse!
    let mut f = fx();
    let usage_screen = "Usage\n\n\n\nPress Esc to close\nType your message or @path/to/file\n";
    let pane = f.show("agy", usage_screen);
    let sess_id = f.tmux(&["display-message", "-p", "-t", &pane.id, "#{session_id}"]);
    let renamed = format!("{}-moved", f.ws.tmux_target_for("agy"));
    f.scratch.track_session(&renamed);
    f.tmux(&["rename-session", "-t", &sess_id, &renamed]);

    assert!(look(&pane, "agy").unwrap().is_none(), "look must refuse a renamed/moved pane");
    assert!(
        matches!(
            press(&pane, &send_command(&pane, &Send::Bytes(b"SHOULD_NOT_SEND".to_vec())), false),
            Pressed::Refused("changed")
        ),
        "press must fail closed atomically when session was renamed"
    );
    let close_res = run_step(
        &pane,
        StepAction::CloseAgyUsage { heading: 0, keys: 4, prompt: 5 },
        50,
    );
    assert!(
        matches!(close_res, Pressed::Refused("changed")),
        "CloseAgyUsage must refuse Escape atomically after session rename"
    );
    assert_eq!(f.got(), b"", "renamed pane must receive zero bytes");

    // 2. Windows layout: rename window after resolving LivePane -> press refuses!
    let mut fw = fx();
    fw.ws.config.tmux.layout = "windows".into();
    let (sess, win) = fw.ws.tmux_session_for("claude");
    let win = win.expect("windows layout must have window name");
    fw.scratch.track_session(&sess);
    std::fs::write(fw.path("keys"), "").unwrap();
    let run = format!("cd '{}'; {RECORD}", fw.tmp.path().display());
    fw.tmux(&["new-session", "-d", "-x", "80", "-y", "50", "-s", &sess, "-n", &win, &run]);
    sleep(ms(500));
    let w_pane = find_pane(&fw.ws, "claude").unwrap();
    let win_id = fw.tmux(&["display-message", "-p", "-t", &w_pane.id, "#{window_id}"]);
    fw.tmux(&["rename-window", "-t", &win_id, "other-win"]);
    assert!(
        matches!(
            press(&w_pane, &send_command(&w_pane, &Send::Bytes(b"NO_WIN_SEND".to_vec())), false),
            Pressed::Refused("changed")
        ),
        "windows layout press must fail closed atomically when window was renamed"
    );
    assert_eq!(fw.got(), b"", "renamed window pane must receive zero bytes");
}

#[test]
fn r3_i4_foreign_marked_session_with_untagged_extra_pane_never_matches_missing_peer() {
    let mut f = fx();
    // Create a managed session owned by `codex`, add an untagged user pane/window, then rename it
    // to `claude`'s session name while `claude` itself is absent.
    let codex_pane = f.start("codex", RECORD);
    let codex_target = f.ws.tmux_target_for("codex");
    let codex_scoped = tmux::scoped_target_tag(&f.ws, &codex_target);
    let sess_id = f.tmux(&["display-message", "-p", "-t", &codex_pane.id, "#{session_id}"]);
    f.tmux(&["set-option", "-p", "-t", &codex_pane.id, "@peerswarm_target", &codex_scoped]);
    f.tmux(&["set-option", "-t", &sess_id, "@peerswarm_managed_target", &codex_scoped]);
    f.tmux(&["new-window", "-t", &sess_id, "-n", "user-shell", "sleep 60"]);

    let claude_sess = f.ws.tmux_target_for("claude");
    f.scratch.track_session(&claude_sess);
    f.tmux(&["rename-session", "-t", &sess_id, &claude_sess]);

    assert_eq!(
        find_pane(&f.ws, "claude").err().unwrap().code,
        "no_pane",
        "extra untagged pane in a foreign-marked session must never be exposed for missing claude"
    );
}

#[test]
fn r4_i4_session_name_with_comma_and_special_chars_remains_controllable() {
    let mut f = fx();
    // Explicit session_name containing comma `,`, brace `}`, and hash `#` (all valid tmux session chars).
    f.ws.config.tmux.session_name = Some("team,one}x#2".into());
    let pane = f.start("claude", RECORD);
    assert!(pane.session_name.contains(','), "expected comma in session name: {}", pane.session_name);
    assert!(look(&pane, "claude").unwrap().is_some(), "look must succeed with comma/special chars");
    assert!(
        matches!(
            press(&pane, &send_command(&pane, &Send::Bytes(b"OK_COMMA".to_vec())), false),
            Pressed::Sent
        ),
        "press must succeed for valid tmux session name containing comma/braces/hash"
    );
    assert_eq!(f.got_after(0, 8), b"OK_COMMA");

    // Once renamed away, the same guard must still fail closed!
    let sess_id = f.tmux(&["display-message", "-p", "-t", &pane.id, "#{session_id}"]);
    let moved = "team,other}x#2";
    f.scratch.track_session(moved);
    f.tmux(&["rename-session", "-t", &sess_id, moved]);
    assert!(
        matches!(
            press(&pane, &send_command(&pane, &Send::Bytes(b"NOPE".to_vec())), false),
            Pressed::Refused("changed")
        ),
        "renamed comma-session pane must still fail closed as changed"
    );
    assert_eq!(f.got(), b"OK_COMMA");
}
