//! Item #1643: video and audio artifacts. `/api/artifact?raw=1` serves them with byte ranges (iOS Safari plays
//! nothing without), in pieces, behind the same sign-in and path checks as every other artifact; the text view and
//! the summary never read their bytes as text.
use super::*;
use peerswarm::{media, push, server, summarizer};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

const DAY: &str = "data/2026/12/30";

fn workspace() -> (TempDir, Workspace, rusqlite::Connection) {
    let (tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    (tmp, ws, conn)
}

fn write(ws: &Workspace, rel: &str, body: &[u8]) -> PathBuf {
    let p = ws.work_dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, body).unwrap();
    p
}

/// Bytes that say where they are: byte i is `i % 251`.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn mp4_box(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = ((body.len() + 8) as u32).to_be_bytes().to_vec();
    out.extend_from_slice(kind);
    out.extend_from_slice(body);
    out
}

/// A file with a real MP4 header (10.5 s, 960x540) and text inside it that a text reader would pick up.
fn small_mp4() -> Vec<u8> {
    let mut mvhd = vec![0u8; 12];
    mvhd.extend_from_slice(&1000u32.to_be_bytes());
    mvhd.extend_from_slice(&10_500u32.to_be_bytes());
    mvhd.extend_from_slice(&[0u8; 80]);
    let mut tkhd = vec![0u8; 40];
    let mut matrix = [0u8; 36];
    matrix[0..4].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    matrix[16..20].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    tkhd.extend_from_slice(&matrix);
    tkhd.extend_from_slice(&(960u32 << 16).to_be_bytes());
    tkhd.extend_from_slice(&(540u32 << 16).to_be_bytes());
    let moov = [mp4_box(b"mvhd", &mvhd), mp4_box(b"trak", &mp4_box(b"tkhd", &tkhd))].concat();
    [mp4_box(b"ftyp", b"isom\0\0\x02\0isomiso2avc1mp41"), mp4_box(b"mdat", b"x264 - core 164 ENCODER_TEXT_IN_BYTES \xff\xfe\0\0"), mp4_box(b"moov", &moov)].concat()
}

struct Reply {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().skip(1).find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
        })
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }
    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| panic!("not JSON ({e}): {}", self.text()))
    }
}

struct Live {
    addr: SocketAddr,
    token: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Live {
    fn start(ws: &Workspace) -> Live {
        let token = push::ensure_operator_keys(ws).unwrap().operator_token;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let (ws_bg, stop_bg) = (ws.clone(), Arc::clone(&stop));
        let handle = thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, Arc::new(AtomicU64::new(1)));
        });
        Live { addr, token, stop, handle: Some(handle) }
    }

    /// One request, sent as written (the caller ends each header line), read to the end of the connection.
    fn send(&self, raw: &str) -> Reply {
        let mut s = TcpStream::connect(self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let cut = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or_else(|| panic!("no header end in {:?}", String::from_utf8_lossy(&buf)));
        let head = String::from_utf8_lossy(&buf[..cut]).to_string();
        let status = head.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
        Reply { status, head, body: buf[cut + 4..].to_vec() }
    }

    /// A signed-in request (operator token) with extra header lines.
    fn req(&self, method: &str, path_q: &str, extra: &str) -> Reply {
        self.send(&format!("{method} {path_q} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n{extra}\r\n", self.token))
    }
    fn get(&self, path_q: &str) -> Reply {
        self.req("GET", path_q, "")
    }
    fn range(&self, path_q: &str, range: &str) -> Reply {
        self.req("GET", path_q, &format!("Range: {range}\r\n"))
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn raw(rel: &str) -> String {
    format!("/api/artifact?path={rel}&raw=1")
}

#[test]
fn test_item1643_media_types_and_headers() {
    let (_tmp, ws, _conn) = workspace();
    let body = pattern(3000);
    let cases = [
        ("clip.mp4", "video/mp4"),
        ("clip.m4v", "video/mp4"),
        ("CLIP.WEBM", "video/webm"),
        ("voice.m4a", "audio/mp4"),
        ("voice.mp3", "audio/mpeg"),
        ("voice.wav", "audio/wav"),
        ("voice.ogg", "audio/ogg"),
    ];
    for (name, _) in cases {
        write(&ws, &format!("{DAY}/{name}"), &body);
    }
    let live = Live::start(&ws);
    for (name, content_type) in cases {
        let r = live.get(&raw(&format!("{DAY}/{name}")));
        assert_eq!(r.status, 200, "{name}: {}", r.head);
        assert_eq!(r.header("Content-Type").as_deref(), Some(content_type), "{name}");
        assert_eq!(r.header("Content-Length").as_deref(), Some("3000"));
        assert_eq!(r.header("Accept-Ranges").as_deref(), Some("bytes"));
        assert_eq!(r.header("X-Content-Type-Options").as_deref(), Some("nosniff"));
        assert_eq!(r.header("Cache-Control").as_deref(), Some("no-store"));
        assert_eq!(r.header("Content-Disposition"), Some(format!("inline; filename=\"{name}\"")));
        assert!(r.header("Content-Range").is_none() && r.header("ETag").is_some());
        assert_eq!(r.body, body, "{name}: the whole file");
    }
    // The Download link: the same bytes as an attachment.
    let d = live.get(&format!("{}&download=1", raw(&format!("{DAY}/clip.mp4"))));
    assert_eq!((d.status, d.header("Content-Disposition")), (200, Some("attachment; filename=\"clip.mp4\"".to_string())));
    assert_eq!(d.header("Content-Type").as_deref(), Some("video/mp4"));
    // The snapshot names the capability the page checks.
    let snap = live.get("/api/snapshot").json();
    assert!(snap["capabilities"].as_array().unwrap().iter().any(|c| c == "artifact.media"));
}

#[test]
fn test_item1643_ranges_206_416_and_head() {
    let (_tmp, ws, _conn) = workspace();
    let body = pattern(200_000); // more than one 64 KiB piece
    let rel = format!("{DAY}/clip.mp4");
    write(&ws, &rel, &body);
    write(&ws, &format!("{DAY}/empty.mp3"), b"");
    let live = Live::start(&ws);
    let url = raw(&rel);
    let n = body.len();

    for (range, start, end) in [
        ("bytes=0-1", 0, 1), // the first request iOS Safari makes
        ("bytes=0-", 0, n - 1),
        ("bytes=0-0", 0, 0),
        ("bytes=65535-65537", 65_535, 65_537), // across the first piece's end
        ("bytes=100000-", 100_000, n - 1),
        ("bytes=199999-199999", n - 1, n - 1), // the last byte
        ("bytes=199990-999999", n - 10, n - 1), // an end past the file
        ("bytes=-1", n - 1, n - 1),
        ("bytes=-1000", n - 1000, n - 1),
        ("bytes=-999999", 0, n - 1),
    ] {
        let r = live.range(&url, range);
        assert_eq!(r.status, 206, "{range}: {}", r.head);
        assert_eq!(r.header("Content-Range"), Some(format!("bytes {start}-{end}/{n}")), "{range}");
        assert_eq!(r.header("Content-Length"), Some((end - start + 1).to_string()), "{range}");
        assert_eq!(r.header("Content-Type").as_deref(), Some("video/mp4"));
        assert_eq!(r.header("Accept-Ranges").as_deref(), Some("bytes"));
        assert_eq!(r.header("X-Content-Type-Options").as_deref(), Some("nosniff"));
        assert_eq!(r.body, &body[start..=end], "{range}: exactly these bytes");
    }

    for range in ["bytes=200000-", "bytes=200000-200001", "bytes=-0", "bytes=99999999999999999999999-"] {
        let r = live.range(&url, range);
        assert_eq!(r.status, 416, "{range}: {}", r.head);
        assert_eq!(r.header("Content-Range"), Some(format!("bytes */{n}")), "{range}");
        assert!(r.body.is_empty(), "{range}");
    }

    // Several ranges, a range that does not parse and another unit: the whole file, 200, never multipart.
    for range in ["bytes=0-1,5-9", "bytes=9-5", "items=0-1", "bytes=abc"] {
        let r = live.range(&url, range);
        assert_eq!((r.status, r.body.len()), (200, n), "{range}: {}", r.head);
        assert!(r.header("Content-Range").is_none(), "{range}");
        assert_eq!(r.header("Content-Type").as_deref(), Some("video/mp4"));
    }
    let two_lines = live.req("GET", &url, "Range: bytes=0-1\r\nRange: bytes=5-9\r\n");
    assert_eq!((two_lines.status, two_lines.body.len()), (200, n), "two Range lines are a list");

    // If-Range: the range holds only for the file the client saw.
    let etag = live.get(&url).header("ETag").unwrap();
    let same = live.req("GET", &url, &format!("Range: bytes=0-9\r\nIf-Range: {etag}\r\n"));
    assert_eq!((same.status, same.body.len()), (206, 10));
    let other = live.req("GET", &url, "Range: bytes=0-9\r\nIf-Range: \"something-else\"\r\n");
    assert_eq!((other.status, other.body.len()), (200, n));

    // HEAD: the status and headers of the GET, and no body.
    let h = live.req("HEAD", &url, "");
    assert_eq!((h.status, h.header("Content-Length"), h.body.len()), (200, Some(n.to_string()), 0));
    assert_eq!(h.header("Accept-Ranges").as_deref(), Some("bytes"));
    assert_eq!(h.header("Content-Type").as_deref(), Some("video/mp4"));
    let h = live.req("HEAD", &url, "Range: bytes=0-1\r\n");
    assert_eq!((h.status, h.header("Content-Range"), h.header("Content-Length"), h.body.len()), (206, Some(format!("bytes 0-1/{n}")), Some("2".to_string()), 0));
    let h = live.req("HEAD", &url, "Range: bytes=200000-\r\n");
    assert_eq!((h.status, h.body.len()), (416, 0));

    // An empty file: 200 with nothing, and no range of it exists.
    let empty = raw(&format!("{DAY}/empty.mp3"));
    let r = live.get(&empty);
    assert_eq!((r.status, r.header("Content-Length"), r.body.len()), (200, Some("0".to_string()), 0));
    assert_eq!(live.range(&empty, "bytes=0-1").status, 416);
    assert_eq!(live.range(&empty, "bytes=-1").status, 416);
}

#[test]
fn test_item1643_sign_in_is_needed_exactly_as_for_other_artifacts() {
    let (_tmp, ws, _conn) = workspace();
    let rel = format!("{DAY}/clip.mp4");
    write(&ws, &rel, &pattern(500));
    write(&ws, &format!("{DAY}/note.md"), b"SECRET_NOTE");
    let live = Live::start(&ws);
    let url = raw(&rel);

    // No sign-in, a wrong token, a made-up cookie: 401 before anything about the file, for media as for text.
    for (what, lines) in [
        ("nothing", String::new()),
        ("wrong token", "X-Operator-Token: wrong\r\n".to_string()),
        ("made-up cookie", "Cookie: peerswarm_session=made-up\r\n".to_string()),
        ("token in the address only", String::new()),
    ] {
        let target = if what == "token in the address only" { format!("{url}&token={}&X-Operator-Token={}", live.token, live.token) } else { url.clone() };
        for (method, extra) in [("GET", ""), ("HEAD", ""), ("GET", "Range: bytes=0-1\r\n")] {
            let r = live.send(&format!("{method} {target} HTTP/1.1\r\nHost: localhost\r\n{lines}{extra}\r\n"));
            assert_eq!(r.status, 401, "{what} {method} {extra}: {}", r.head);
            assert!(r.header("Accept-Ranges").is_none() && r.header("Content-Range").is_none());
            assert!(!r.body.windows(8).any(|w| w == &pattern(8)[..]), "{what}: no file bytes");
        }
        let missing = live.send(&format!("GET {} HTTP/1.1\r\nHost: localhost\r\n{lines}\r\n", raw(&format!("{DAY}/not-there.mp4"))));
        assert_eq!(missing.status, 401, "{what}: a signed-out caller does not learn which files exist");
        let text = live.send(&format!("GET /api/artifact?path={DAY}/note.md HTTP/1.1\r\nHost: localhost\r\n{lines}\r\n"));
        assert_eq!(text.status, 401, "{what}: the same answer as a text artifact");
    }
    // A request from another site is refused before sign-in is even looked at.
    let foreign = live.req("GET", &url, "Origin: https://evil.example\r\nSec-Fetch-Site: cross-site\r\n");
    assert_eq!(foreign.status, 403, "{}", foreign.head);
    assert!(foreign.body.len() < 400);

    // What <video> sends: the session cookie and a Range, no token header.
    let sess = live.req("POST", "/api/operator/session", "X-PeerSwarm-Auth-Epoch: 0\r\nContent-Length: 0\r\n");
    assert_eq!(sess.status, 200, "{} {}", sess.head, sess.text());
    let cookie = sess.header("Set-Cookie").expect("a session cookie").split(';').next().unwrap().trim().to_string();
    let r = live.send(&format!("GET {url} HTTP/1.1\r\nHost: localhost\r\nCookie: {cookie}\r\nRange: bytes=0-1\r\n\r\n"));
    assert_eq!((r.status, r.body.as_slice()), (206, &pattern(2)[..]), "{}", r.head);
    assert!(!r.head.contains(&live.token), "the token is not echoed");
}

#[test]
fn test_item1643_paths_links_and_refused_types() {
    let (tmp, ws, _conn) = workspace();
    let body = pattern(900);
    let real = write(&ws, &format!("{DAY}/clip.mp4"), &body);
    // Outside the artifact store: a video next to the workspace, and links to it from inside.
    let outside = tmp.path().join("outside.mp4");
    std::fs::write(&outside, b"OUTSIDE_BYTES").unwrap();
    let link = |name: &str, to: &Path| std::os::unix::fs::symlink(to, ws.work_dir.join(format!("{DAY}/{name}"))).unwrap();
    link("escape.mp4", &outside);
    link("alias.mp4", &real); // a link that stays inside is followed, as for every artifact
    link("alias.txt", &real); // the type is the target's
    let page = write(&ws, &format!("{DAY}/page.html"), b"<script>alert(1)</script>");
    link("page.mp4", &page); // a media name on a page: the target decides
    link("job-x.mp4", &write(&ws, &format!("{DAY}/job-foo.log"), b"RAW_JOB_LOG")); // a raw job file behind a media name
    for name in ["x.mov", "x.svg", "x.htm", "x.xhtml", "x.pdf", "x.mkv", "x.js", "x.mp4.html", "noext"] {
        write(&ws, &format!("{DAY}/{name}"), b"<svg onload=alert(1)>");
    }
    std::fs::create_dir_all(ws.work_dir.join(format!("{DAY}/folder.mp4"))).unwrap();
    let live = Live::start(&ws);

    for (q, status) in [
        (raw("data/../../outside.mp4"), 403),
        (raw("data/2026/12/30/../../../../outside.mp4"), 403),
        (raw("data%2F..%2F..%2Foutside.mp4"), 403),
        (raw("/etc/hostname.mp4"), 403),
        (raw(&outside.to_string_lossy()), 403),
        (raw(&format!("{DAY}/escape.mp4")), 403),
        (raw(&format!("{DAY}/job-x.mp4")), 403),
        (raw(&format!("{DAY}/folder.mp4")), 403),
        (raw(&format!("{DAY}/not-there.mp4")), 404),
    ] {
        for extra in ["", "Range: bytes=0-1\r\n"] {
            let r = live.req("GET", &q, extra);
            assert_eq!(r.status, status, "{q} {extra}: {}", r.head);
            let text = r.text();
            assert!(!text.contains("OUTSIDE") && !text.contains("RAW_JOB_LOG"), "{q} leaked a file");
        }
    }
    for name in ["alias.mp4", "alias.txt"] {
        let r = live.range(&raw(&format!("{DAY}/{name}")), "bytes=10-19");
        assert_eq!((r.status, r.body.as_slice()), (206, &body[10..20]), "{name}: {}", r.head);
        assert_eq!(r.header("Content-Type").as_deref(), Some("video/mp4"));
        assert_eq!(r.header("Content-Disposition").as_deref(), Some("inline; filename=\"clip.mp4\""), "{name}: named after the file it is");
    }
    // Nothing that a browser could run or draw as a page goes out raw, whatever it is called.
    for name in ["x.mov", "x.svg", "x.htm", "x.xhtml", "x.pdf", "x.mkv", "x.js", "x.mp4.html", "noext", "page.html", "page.mp4"] {
        for extra in ["", "Range: bytes=0-1\r\n"] {
            let r = live.req("GET", &raw(&format!("{DAY}/{name}")), extra);
            assert_eq!(r.status, 400, "{name}: {}", r.head);
            assert_eq!(r.header("Content-Type").as_deref(), Some("application/json"));
            assert!(!r.text().contains("alert(1)"), "{name} leaked its bytes");
        }
    }
    // An image answers as before: the whole file, whatever Range says.
    write(&ws, &format!("{DAY}/pic.png"), &body);
    let img = live.range(&raw(&format!("{DAY}/pic.png")), "bytes=0-1");
    assert_eq!((img.status, img.header("Content-Type").as_deref(), img.body.len()), (200, Some("image/png"), 900));
}

#[test]
fn test_item1643_size_limit_is_said_plainly() {
    let (_tmp, ws, _conn) = workspace();
    let at_limit = format!("{DAY}/at-limit.mp4");
    let over = format!("{DAY}/over.mp4");
    // Sparse files: the sizes are real, the disk use is not.
    for (rel, len) in [(&at_limit, media::MAX_MEDIA_BYTES), (&over, media::MAX_MEDIA_BYTES + 1)] {
        let f = std::fs::File::create(write(&ws, rel, b"")).unwrap();
        f.set_len(len).unwrap();
    }
    let live = Live::start(&ws);
    for (method, extra) in [("GET", ""), ("GET", "Range: bytes=0-1\r\n"), ("HEAD", "")] {
        let r = live.req(method, &raw(&over), extra);
        assert_eq!(r.status, 413, "{method} {extra}: {}", r.head);
        assert!(r.header("Accept-Ranges").is_none());
        if method == "GET" {
            let j = r.json();
            assert!(j["error"].as_str().unwrap().contains("at most 128 MiB"), "{j}");
            assert_eq!((j["size_bytes"].as_u64(), j["max_bytes"].as_u64()), (Some(media::MAX_MEDIA_BYTES + 1), Some(media::MAX_MEDIA_BYTES)));
        } else {
            assert!(r.body.is_empty());
        }
    }
    // Exactly at the limit is served, and the far end is one seek away (nothing is read whole).
    let started = Instant::now();
    let r = live.range(&raw(&at_limit), "bytes=-2");
    assert_eq!((r.status, r.body.as_slice()), (206, &[0u8, 0][..]), "{}", r.head);
    assert_eq!(r.header("Content-Range"), Some(format!("bytes {}-{}/{}", media::MAX_MEDIA_BYTES - 2, media::MAX_MEDIA_BYTES - 1, media::MAX_MEDIA_BYTES)));
    assert!(started.elapsed() < Duration::from_secs(5), "the last two bytes of 128 MiB took {:?}", started.elapsed());
    // The text view says the same before the player is ever drawn.
    let j = live.get(&format!("/api/artifact?path={over}")).json();
    assert_eq!((j["media"]["playable"].as_bool(), j["media"]["max_bytes"].as_u64()), (Some(false), Some(media::MAX_MEDIA_BYTES)));
    assert_eq!(live.get(&format!("/api/artifact?path={at_limit}")).json()["media"]["playable"], true);
}

#[test]
fn test_item1643_a_stalled_player_blocks_nobody() {
    let (_tmp, ws, _conn) = workspace();
    let big = format!("{DAY}/big.mp4");
    let f = std::fs::File::create(write(&ws, &big, b"")).unwrap();
    f.set_len(64 * 1024 * 1024).unwrap();
    let small = format!("{DAY}/small.mp4");
    let body = pattern(4096);
    write(&ws, &small, &body);
    let live = Live::start(&ws);

    // Players that asked for the whole file and then take nothing: each holds its own thread, in a blocked write.
    let stalled: Vec<TcpStream> = (0..8)
        .map(|_| {
            let mut s = TcpStream::connect(live.addr).unwrap();
            s.write_all(format!("GET {} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n", raw(&big), live.token).as_bytes()).unwrap();
            s
        })
        .collect();
    thread::sleep(Duration::from_millis(300));

    // Meanwhile: many small range requests at once, and ordinary dashboard requests, all answered promptly.
    let started = Instant::now();
    thread::scope(|scope| {
        let live = &live;
        let (small, body) = (&small, &body);
        let workers: Vec<_> = (0..48usize)
            .map(|i| {
                scope.spawn(move || {
                    let (a, b) = (i * 80, i * 80 + 79);
                    let r = live.range(&raw(small), &format!("bytes={a}-{b}"));
                    assert_eq!((r.status, r.body.as_slice()), (206, &body[a..=b]), "range {i}: {}", r.head);
                })
            })
            .collect();
        let snap = live.get("/api/snapshot");
        assert_eq!(snap.status, 200);
        let session = live.get("/api/operator/session");
        assert_eq!(session.status, 200);
        for w in workers {
            w.join().unwrap();
        }
    });
    assert!(started.elapsed() < Duration::from_secs(15), "requests waited on stalled players: {:?}", started.elapsed());
    drop(stalled);
}

#[test]
fn test_item1643_no_lossy_text_and_no_model_summary_for_media() {
    let (_tmp, ws, conn) = workspace();
    let rel = format!("{DAY}/clip.mp4");
    let bytes = small_mp4();
    let real = write(&ws, &rel, &bytes);
    let live = Live::start(&ws);

    // The text view: named as binary, with what the header says, and none of its bytes as text.
    let r = live.get(&format!("/api/artifact?path={rel}"));
    let j = r.json();
    assert_eq!(r.status, 200);
    assert_eq!((j["binary"].as_bool(), j["content"].as_str(), j["truncated"].as_bool()), (Some(true), Some(""), Some(false)));
    assert_eq!(j["size_bytes"].as_u64(), Some(bytes.len() as u64));
    assert_eq!(j["media"]["kind"], "video");
    assert_eq!(j["media"]["content_type"], "video/mp4");
    assert_eq!((j["media"]["duration_ms"].as_u64(), j["media"]["width"].as_u64(), j["media"]["height"].as_u64()), (Some(10_500), Some(960), Some(540)));
    assert!(!r.text().contains("ENCODER_TEXT_IN_BYTES") && !r.text().contains("ftyp"), "{}", r.text());

    // Audio, and a header that says nothing: the type and size are still true.
    write(&ws, &format!("{DAY}/voice.ogg"), b"OggS\0\x02 not much of a header");
    let j = live.get(&format!("/api/artifact?path={DAY}/voice.ogg")).json();
    assert_eq!((j["binary"].as_bool(), j["media"]["kind"].as_str(), j["media"]["duration_ms"].is_null()), (Some(true), Some("audio"), true));

    // Another binary file (no media name): no lossy text either. Text stays text, and is cut at 512 KiB.
    write(&ws, &format!("{DAY}/weights.bin"), b"\x7fELF\0\0\0BINARY_WORDS");
    let j = live.get(&format!("/api/artifact?path={DAY}/weights.bin")).json();
    assert_eq!((j["binary"].as_bool(), j["content"].as_str(), j["media"].is_null()), (Some(true), Some(""), true));
    write(&ws, &format!("{DAY}/note.md"), "# Note\ncaf\u{e9}\n".as_bytes());
    let j = live.get(&format!("/api/artifact?path={DAY}/note.md")).json();
    assert_eq!((j["binary"].as_bool(), j["content"].as_str(), j["truncated"].as_bool()), (Some(false), Some("# Note\ncaf\u{e9}\n"), Some(false)));
    write(&ws, &format!("{DAY}/long.log"), "line\n".repeat(120_000).as_bytes());
    let j = live.get(&format!("/api/artifact?path={DAY}/long.log")).json();
    assert_eq!((j["truncated"].as_bool(), j["size_bytes"].as_u64(), j["content"].as_str().map(str::len)), (Some(true), Some(600_000), Some(512 * 1024)));

    // A summary written earlier from the file's bytes, and a request waiting for another one.
    summarizer::upsert_summary(&conn, "artifact", &rel, "old-hash", "Magi2 Anime Clip Encode", "A 10-second clip encoded with x264 at CRF 17.", "deepseek").unwrap();
    summarizer::enqueue_summary_request(&conn, "artifact", &rel).unwrap();
    let in_snapshot = |conn: &rusqlite::Connection| {
        summarizer::load_summary_map_for_workspace(&ws, conn).unwrap().get("artifact").is_some_and(|m| m.contains_key(&rel))
    };
    assert!(!in_snapshot(&conn), "the stored row is left out of the snapshot before anyone opens the file");
    let count = |table: &str| -> i64 {
        conn.query_row(&format!("SELECT COUNT(*) FROM {table} WHERE entity_type='artifact' AND entity_id=?1"), [&rel], |r| r.get(0)).unwrap()
    };
    conn.execute(
        "INSERT INTO summarizer_retries (entity_type, entity_id, source_hash, failures, last_failure_at, retry_at) VALUES ('artifact', ?1, 'old-hash', 1, '2026-12-30T00:00:00Z', '2026-12-30T01:00:00Z')",
        [&rel],
    )
    .unwrap();
    assert_eq!((count("llm_summaries"), count("summary_requests"), count("summarizer_retries")), (1, 1, 1));

    let r = live.get(&format!("/api/summary?kind=artifact&id={rel}"));
    let j = r.json();
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(j["summary"].as_str(), Some(format!("MP4 video, {} B, 0:11, 960x540", bytes.len()).as_str()));
    assert_eq!((j["model"].as_str(), j["source"].as_str(), j["short_title"].as_str()), (Some("local"), Some("local"), Some("clip.mp4")));
    assert!(!r.text().contains("x264") && !r.text().contains("Anime"), "the old summary is gone: {}", r.text());
    assert_eq!((count("llm_summaries"), count("summary_requests"), count("summarizer_retries")), (0, 0, 0), "stored row, queued request and waiting retry are deleted");

    // Through a link with a plain name, and for the other binary file: nothing is queued for a model.
    std::os::unix::fs::symlink(&real, ws.work_dir.join(format!("{DAY}/alias.txt"))).unwrap();
    let via_link = summarizer::lookup_or_request_summary(&ws, &conn, "artifact", &format!("{DAY}/alias.txt")).unwrap();
    assert!(matches!(via_link, summarizer::SummaryLookupOutcome::Ready(ref s) if s.model == "local" && s.summary.starts_with("MP4 video")));
    summarizer::upsert_summary(&conn, "artifact", &format!("{DAY}/weights.bin"), "h", "Weights", "Garbage read as text.", "deepseek").unwrap();
    let other = summarizer::lookup_or_request_summary(&ws, &conn, "artifact", &format!("{DAY}/weights.bin")).unwrap();
    assert!(matches!(other, summarizer::SummaryLookupOutcome::Ready(ref s) if s.model == "local" && s.summary == "Binary file, 19 B"), "a line of facts, not the stored text");
    // A binary type that had no summary before (by its name) still has none.
    write(&ws, &format!("{DAY}/paper.pdf"), b"%PDF-1.7\0");
    assert!(matches!(summarizer::lookup_or_request_summary(&ws, &conn, "artifact", &format!("{DAY}/paper.pdf")).unwrap(), summarizer::SummaryLookupOutcome::NotFound(_)));
    let queued: i64 = conn.query_row("SELECT (SELECT COUNT(*) FROM summary_requests) + (SELECT COUNT(*) FROM llm_summaries WHERE entity_type='artifact')", [], |r| r.get(0)).unwrap();
    assert_eq!(queued, 0);
    // A text artifact is still summarized as before (queued, or off when no model is configured).
    let text = summarizer::lookup_or_request_summary(&ws, &conn, "artifact", &format!("{DAY}/note.md")).unwrap();
    assert!(matches!(text, summarizer::SummaryLookupOutcome::Pending { .. } | summarizer::SummaryLookupOutcome::Disabled { .. }));
}
