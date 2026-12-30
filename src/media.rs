//! Item #1643: video and audio artifacts for the dashboard (`artifact.media`).
//!
//! What is here has no socket and no workspace in it: which extensions are media and what type they are served as,
//! what a `Range` header asks for, the name a download gets, whether the head of a file is binary, and the length and
//! picture size that a few small reads of an MP4 or WAV header give. `server.rs` does the serving.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// The most `/api/artifact?raw=1` plays or downloads of one media file.
pub const MAX_MEDIA_BYTES: u64 = 128 * 1024 * 1024;
/// A media file is read and sent in pieces of this size, never whole.
pub const STREAM_CHUNK_BYTES: usize = 64 * 1024;
/// How much of a file's head decides whether it is binary.
pub const BINARY_SNIFF_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Video,
    Audio,
}

impl MediaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MediaKind::Video => "video",
            MediaKind::Audio => "audio",
        }
    }
}

/// One servable media type. The list is closed: an extension that is not here is not media.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaType {
    pub kind: MediaKind,
    pub content_type: &'static str,
    /// The format's name in a sentence: "MP4 video".
    pub label: &'static str,
}

/// The media type of a lowercase extension. `.mov` is left out on purpose: Chrome does not play `video/quicktime`
/// reliably, and a type that only one browser plays is a download, not a player.
pub fn media_type_for_ext(ext: &str) -> Option<MediaType> {
    let (kind, content_type, label) = match ext {
        "mp4" => (MediaKind::Video, "video/mp4", "MP4 video"),
        "m4v" => (MediaKind::Video, "video/mp4", "M4V video"),
        "webm" => (MediaKind::Video, "video/webm", "WebM video"),
        "m4a" => (MediaKind::Audio, "audio/mp4", "M4A audio"),
        "mp3" => (MediaKind::Audio, "audio/mpeg", "MP3 audio"),
        "wav" => (MediaKind::Audio, "audio/wav", "WAV audio"),
        "ogg" => (MediaKind::Audio, "audio/ogg", "Ogg audio"),
        _ => return None,
    };
    Some(MediaType { kind, content_type, label })
}

/// The media type a path's extension names, whatever its case.
pub fn media_type_for_path(path: &Path) -> Option<MediaType> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    media_type_for_ext(&ext)
}

/// What a request's `Range` header asks of a file of `size` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeOutcome {
    /// No usable range: answer 200 with the whole file.
    Whole,
    /// Answer 206 with bytes `start..=end`.
    Partial { start: u64, end: u64 },
    /// Answer 416: the range is well formed and names nothing in the file.
    Unsatisfiable,
}

/// Reads one `bytes=` range (RFC 9110 §14). A header that does not parse, or another unit, is ignored as the RFC
/// says. Several ranges are answered with the whole file: this server never sends `multipart/byteranges`.
pub fn resolve_range(header: Option<&str>, size: u64) -> RangeOutcome {
    let Some(raw) = header.map(str::trim).filter(|h| !h.is_empty()) else {
        return RangeOutcome::Whole;
    };
    let Some((unit, spec)) = raw.split_once('=') else {
        return RangeOutcome::Whole;
    };
    if !unit.trim().eq_ignore_ascii_case("bytes") || spec.contains(',') {
        return RangeOutcome::Whole;
    }
    let Some((first, last)) = spec.trim().split_once('-') else {
        return RangeOutcome::Whole;
    };
    let (first, last) = (first.trim(), last.trim());
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    // A number too long for u64 is still a number: it is past the end of any file.
    let number = |s: &str| s.parse::<u64>().unwrap_or(u64::MAX);
    if first.is_empty() {
        // `-n`: the last n bytes.
        if !digits(last) {
            return RangeOutcome::Whole;
        }
        let n = number(last);
        if n == 0 || size == 0 {
            return RangeOutcome::Unsatisfiable;
        }
        return RangeOutcome::Partial { start: size.saturating_sub(n), end: size - 1 };
    }
    if !digits(first) || !(last.is_empty() || digits(last)) {
        return RangeOutcome::Whole;
    }
    let start = number(first);
    let end = if last.is_empty() { u64::MAX } else { number(last) };
    if end < start {
        return RangeOutcome::Whole;
    }
    if start >= size {
        return RangeOutcome::Unsatisfiable;
    }
    RangeOutcome::Partial { start, end: end.min(size - 1) }
}

/// A validator made of the file's size and modification time only (never its contents).
pub fn etag_for(size: u64, modified: Option<std::time::SystemTime>) -> String {
    let nanos = modified
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("\"{size:x}-{nanos:x}\"")
}

/// The file name for `Content-Disposition`: letters, digits, `.`, `_` and `-` stay, everything else becomes `_`, so
/// the name needs no quoting rules and cannot end the header.
pub fn safe_download_name(path: &Path) -> String {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let mut out: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .collect();
    while out.starts_with('.') {
        out.remove(0);
    }
    if out.len() > 120 {
        // Keep the end: the extension is there.
        out = out.split_off(out.len() - 120);
    }
    if out.is_empty() {
        out.push_str("file");
    }
    out
}

/// Whether the head of a file is binary: a NUL byte in its first [`BINARY_SNIFF_BYTES`].
pub fn looks_binary(head: &[u8]) -> bool {
    head[..head.len().min(BINARY_SNIFF_BYTES)].contains(&0)
}

/// What a file's own header says about it. Every field is absent when the header does not say.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MediaProbe {
    pub duration_ms: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

/// At most this many boxes or chunks are stepped over on one level before the probe gives up.
const PROBE_MAX_HOPS: usize = 64;

/// Length and picture size from the container header, in a handful of small reads: the `moov` box of an MP4-family
/// file (mp4, m4v, m4a) or the `fmt ` and `data` chunks of a WAV. Other types, and any header that is odd or cut
/// short, give an empty answer: this is a label, not a check.
pub fn probe<R: Read + Seek>(ext: &str, file: &mut R, size: u64) -> MediaProbe {
    match ext {
        "mp4" | "m4v" | "m4a" => probe_mp4(file, size).unwrap_or_default(),
        "wav" => probe_wav(file, size).unwrap_or_default(),
        _ => MediaProbe::default(),
    }
}

/// Probes the file at `path`, by its extension.
pub fn probe_path(path: &Path) -> MediaProbe {
    let ext = path.extension().and_then(|e| e.to_str()).map(|e| e.to_ascii_lowercase()).unwrap_or_default();
    let Ok(mut file) = std::fs::File::open(path) else {
        return MediaProbe::default();
    };
    let size = file.metadata().map(|m| m.len()).unwrap_or(0);
    probe(&ext, &mut file, size)
}

fn read_at<R: Read + Seek>(file: &mut R, at: u64, buf: &mut [u8]) -> Option<()> {
    file.seek(SeekFrom::Start(at)).ok()?;
    file.read_exact(buf).ok()
}

fn be32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

fn be64(b: &[u8]) -> u64 {
    u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// One ISO BMFF box: its four-letter type, where its body starts and where the box ends.
struct Mp4Box {
    kind: [u8; 4],
    body: u64,
    end: u64,
}

fn mp4_box_at<R: Read + Seek>(file: &mut R, at: u64, limit: u64) -> Option<Mp4Box> {
    if at.checked_add(8)? > limit {
        return None;
    }
    let mut head = [0u8; 8];
    read_at(file, at, &mut head)?;
    let kind = [head[4], head[5], head[6], head[7]];
    let (len, head_len) = match be32(&head) {
        0 => (limit - at, 8),
        1 => {
            let mut large = [0u8; 8];
            read_at(file, at + 8, &mut large)?;
            (be64(&large), 16)
        }
        n => (u64::from(n), 8),
    };
    let end = at.checked_add(len)?;
    if len < head_len || end > limit {
        return None;
    }
    Some(Mp4Box { kind, body: at + head_len, end })
}

/// The first box of type `kind` among the boxes in `from..limit`.
fn mp4_find<R: Read + Seek>(file: &mut R, from: u64, limit: u64, kind: &[u8; 4]) -> Option<Mp4Box> {
    let mut at = from;
    for _ in 0..PROBE_MAX_HOPS {
        let b = mp4_box_at(file, at, limit)?;
        if &b.kind == kind {
            return Some(b);
        }
        at = b.end;
    }
    None
}

fn probe_mp4<R: Read + Seek>(file: &mut R, size: u64) -> Option<MediaProbe> {
    let moov = mp4_find(file, 0, size, b"moov")?;
    let mut out = MediaProbe::default();
    if let Some(mvhd) = mp4_find(file, moov.body, moov.end, b"mvhd") {
        let mut b = [0u8; 32];
        let have = (mvhd.end - mvhd.body).min(32) as usize;
        if read_at(file, mvhd.body, &mut b[..have]).is_some() {
            // version 0: created, modified, timescale, duration as 4 bytes each; version 1: 8, 8, 4, 8.
            let (timescale, duration) = match (b[0], have) {
                (0, 20..) => (be32(&b[12..]), u64::from(be32(&b[16..]))),
                (1, 32) => (be32(&b[20..]), be64(&b[24..])),
                _ => (0, 0),
            };
            let unknown = duration == u64::MAX || (b[0] == 0 && duration == u64::from(u32::MAX));
            if timescale > 0 && duration > 0 && !unknown {
                out.duration_ms = Some((u128::from(duration) * 1000 / u128::from(timescale)).min(u128::from(u64::MAX)) as u64);
            }
        }
    }
    // The first track with a picture size. The size is the last 8 bytes of `tkhd` (16.16 fixed point), after the
    // 36-byte matrix: a matrix that turns the picture a quarter swaps the two.
    let mut at = moov.body;
    for _ in 0..PROBE_MAX_HOPS {
        let Some(b) = mp4_box_at(file, at, moov.end) else { break };
        at = b.end;
        if &b.kind != b"trak" {
            continue;
        }
        let Some(tkhd) = mp4_find(file, b.body, b.end, b"tkhd") else { continue };
        if tkhd.end - tkhd.body < 44 {
            continue;
        }
        let mut tail = [0u8; 44];
        if read_at(file, tkhd.end - 44, &mut tail).is_none() {
            continue;
        }
        let (w, h) = (be32(&tail[36..]) >> 16, be32(&tail[40..]) >> 16);
        if w == 0 || h == 0 {
            continue;
        }
        let (ma, mb, mc, md) = (be32(&tail[0..]), be32(&tail[4..]), be32(&tail[12..]), be32(&tail[16..]));
        let quarter_turn = ma == 0 && md == 0 && mb != 0 && mc != 0;
        (out.width, out.height) = if quarter_turn { (Some(h), Some(w)) } else { (Some(w), Some(h)) };
        break;
    }
    Some(out)
}

fn probe_wav<R: Read + Seek>(file: &mut R, size: u64) -> Option<MediaProbe> {
    let mut riff = [0u8; 12];
    read_at(file, 0, &mut riff)?;
    if &riff[0..4] != b"RIFF" || &riff[8..12] != b"WAVE" {
        return None;
    }
    let (mut at, mut byte_rate) = (12u64, 0u64);
    for _ in 0..PROBE_MAX_HOPS {
        let mut head = [0u8; 8];
        if at.checked_add(8)? > size {
            return None;
        }
        read_at(file, at, &mut head)?;
        let len = u64::from(u32::from_le_bytes([head[4], head[5], head[6], head[7]]));
        match &head[0..4] {
            b"fmt " if len >= 12 => {
                let mut fmt = [0u8; 12];
                read_at(file, at + 8, &mut fmt)?;
                byte_rate = u64::from(u32::from_le_bytes([fmt[8], fmt[9], fmt[10], fmt[11]]));
            }
            b"data" => {
                if byte_rate == 0 {
                    return None;
                }
                // A streamed WAV says 0 or 0xFFFFFFFF here: what is really in the file counts.
                let data = len.min(size.saturating_sub(at + 8));
                return Some(MediaProbe { duration_ms: Some(data * 1000 / byte_rate), ..MediaProbe::default() });
            }
            _ => {}
        }
        at = at.checked_add(8 + len + (len & 1))?;
    }
    None
}

/// `m:ss`, or `h:mm:ss` from an hour up.
pub fn format_duration(ms: u64) -> String {
    let total = (ms + 500) / 1000;
    let (h, m, s) = (total / 3600, (total % 3600) / 60, total % 60);
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

/// One true line about a media file: "MP4 video, 2.5 MiB, 0:10, 960x540".
pub fn describe(mt: &MediaType, size: u64, probe: &MediaProbe) -> String {
    let mut parts = vec![mt.label.to_string(), crate::artifact::format_human_bytes(size)];
    if let Some(ms) = probe.duration_ms {
        parts.push(format_duration(ms));
    }
    if let (MediaKind::Video, Some(w), Some(h)) = (mt.kind, probe.width, probe.height) {
        parts.push(format!("{w}x{h}"));
    }
    parts.join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn media_types_are_a_closed_list() {
        for (ext, ct) in [
            ("mp4", "video/mp4"),
            ("m4v", "video/mp4"),
            ("webm", "video/webm"),
            ("m4a", "audio/mp4"),
            ("mp3", "audio/mpeg"),
            ("wav", "audio/wav"),
            ("ogg", "audio/ogg"),
        ] {
            assert_eq!(media_type_for_ext(ext).unwrap().content_type, ct);
        }
        for ext in ["mov", "html", "htm", "svg", "pdf", "mkv", "avi", "js", "xhtml", "", "MP4"] {
            assert!(media_type_for_ext(ext).is_none(), "{ext} must not be media");
        }
        assert_eq!(media_type_for_path(Path::new("a/Clip.MP4")).unwrap().kind, MediaKind::Video);
        assert!(media_type_for_path(Path::new("a/clip.mp4.html")).is_none());
        assert!(media_type_for_path(Path::new("a/mp4")).is_none());
    }

    #[test]
    fn ranges() {
        use RangeOutcome::*;
        let r = |h: &str| resolve_range(Some(h), 1000);
        assert_eq!(resolve_range(None, 1000), Whole);
        assert_eq!(r("bytes=0-1"), Partial { start: 0, end: 1 }, "the first request iOS Safari makes");
        assert_eq!(r("bytes=0-"), Partial { start: 0, end: 999 });
        assert_eq!(r("bytes=999-"), Partial { start: 999, end: 999 });
        assert_eq!(r("bytes=200-299"), Partial { start: 200, end: 299 });
        assert_eq!(r("bytes=990-5000"), Partial { start: 990, end: 999 }, "an end past the file is cut");
        assert_eq!(r("bytes=-1"), Partial { start: 999, end: 999 });
        assert_eq!(r("bytes=-100"), Partial { start: 900, end: 999 });
        assert_eq!(r("bytes=-5000"), Partial { start: 0, end: 999 }, "a suffix longer than the file is all of it");
        assert_eq!(r("Bytes = 5 - 9"), Partial { start: 5, end: 9 });
        assert_eq!(r("bytes=1000-"), Unsatisfiable);
        assert_eq!(r("bytes=1000-1001"), Unsatisfiable);
        assert_eq!(r("bytes=-0"), Unsatisfiable);
        assert_eq!(r("bytes=99999999999999999999999999-"), Unsatisfiable);
        assert_eq!(r("bytes=0-99999999999999999999999999"), Partial { start: 0, end: 999 });
        for ignored in ["bytes=0-1,5-9", "bytes=9-5", "items=0-1", "bytes=a-b", "bytes=", "bytes=-", "bytes=5", "0-1", "bytes=-x", "bytes=+1-2", "bytes=1-2x"] {
            assert_eq!(r(ignored), Whole, "{ignored}");
        }
        assert_eq!(resolve_range(Some("bytes=0-"), 0), Unsatisfiable);
        assert_eq!(resolve_range(Some("bytes=-5"), 0), Unsatisfiable);
        assert_eq!(resolve_range(Some("bytes=0-1,5-9"), 0), Whole);
    }

    #[test]
    fn download_names_cannot_leave_the_header() {
        assert_eq!(safe_download_name(Path::new("/x/clip-1_a.mp4")), "clip-1_a.mp4");
        assert_eq!(safe_download_name(Path::new("/x/a\"b\r\nc d;é.mp4")), "a_b__c_d__.mp4");
        assert_eq!(safe_download_name(Path::new("/x/.hidden.mp3")), "hidden.mp3");
        assert_eq!(safe_download_name(Path::new("/")), "file");
        let long = format!("/x/{}.webm", "a".repeat(300));
        let name = safe_download_name(Path::new(&long));
        assert!(name.len() == 120 && name.ends_with(".webm"));
    }

    #[test]
    fn binary_is_a_nul_in_the_head() {
        assert!(!looks_binary(b""));
        assert!(!looks_binary("plain text, with caf\u{e9}\n".as_bytes()));
        assert!(looks_binary(b"\0\0\0\x18ftypisom"));
        let mut late = vec![b'a'; BINARY_SNIFF_BYTES];
        late.push(0);
        assert!(!looks_binary(&late), "only the head is looked at");
    }

    fn mp4_box(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        let mut out = ((body.len() + 8) as u32).to_be_bytes().to_vec();
        out.extend_from_slice(kind);
        out.extend_from_slice(body);
        out
    }

    fn tkhd(w: u32, h: u32, quarter_turn: bool) -> Vec<u8> {
        let mut body = vec![0u8; 40];
        let one = 0x0001_0000u32.to_be_bytes();
        let mut matrix = [0u8; 36];
        if quarter_turn {
            matrix[4..8].copy_from_slice(&one);
            matrix[12..16].copy_from_slice(&0xFFFF_0000u32.to_be_bytes());
        } else {
            matrix[0..4].copy_from_slice(&one);
            matrix[16..20].copy_from_slice(&one);
        }
        matrix[32..36].copy_from_slice(&0x4000_0000u32.to_be_bytes());
        body.extend_from_slice(&matrix);
        body.extend_from_slice(&(w << 16).to_be_bytes());
        body.extend_from_slice(&(h << 16).to_be_bytes());
        mp4_box(b"tkhd", &body)
    }

    fn mp4(timescale: u32, duration: u32, tracks: &[Vec<u8>], moov_first: bool) -> Vec<u8> {
        let mut mvhd = vec![0u8; 12];
        mvhd.extend_from_slice(&timescale.to_be_bytes());
        mvhd.extend_from_slice(&duration.to_be_bytes());
        mvhd.extend_from_slice(&[0u8; 80]);
        let mut moov = mp4_box(b"mvhd", &mvhd);
        for t in tracks {
            moov.extend_from_slice(&mp4_box(b"trak", t));
        }
        let (ftyp, mdat, moov) = (mp4_box(b"ftyp", b"isom\0\0\x02\0isomiso2"), mp4_box(b"mdat", &[7u8; 5000]), mp4_box(b"moov", &moov));
        if moov_first { [ftyp, moov, mdat].concat() } else { [ftyp, mdat, moov].concat() }
    }

    fn probed(ext: &str, bytes: &[u8]) -> MediaProbe {
        probe(ext, &mut Cursor::new(bytes), bytes.len() as u64)
    }

    #[test]
    fn mp4_header_gives_length_and_size() {
        let audio_then_video = [tkhd(0, 0, false), tkhd(960, 540, false)];
        for moov_first in [true, false] {
            let p = probed("mp4", &mp4(1000, 10_042, &audio_then_video, moov_first));
            assert_eq!(p, MediaProbe { duration_ms: Some(10_042), width: Some(960), height: Some(540) });
        }
        let phone = probed("mp4", &mp4(600, 1800, &[tkhd(1920, 1080, true)], true));
        assert_eq!((phone.duration_ms, phone.width, phone.height), (Some(3000), Some(1080), Some(1920)), "a quarter turn swaps the sides");
        let audio = probed("m4a", &mp4(44_100, 441_000, &[tkhd(0, 0, false)], true));
        assert_eq!(audio, MediaProbe { duration_ms: Some(10_000), width: None, height: None });
        assert_eq!(probed("mp4", &mp4(0, 5, &[], true)).duration_ms, None, "no timescale, no length");
    }

    #[test]
    fn odd_headers_give_nothing_and_never_panic() {
        let good = mp4(1000, 10_000, &[tkhd(960, 540, false)], false);
        for cut in [0, 1, 7, 8, 20, 30, good.len() - 60, good.len() - 1] {
            let _ = probed("mp4", &good[..cut]);
        }
        assert_eq!(probed("mp4", b"not a video at all, just text"), MediaProbe::default());
        assert_eq!(probed("mp4", &[0, 0, 0, 0, b'm', b'o', b'o', b'v']), MediaProbe::default());
        assert_eq!(probed("mp4", &[0, 0, 0, 1, b'f', b't', b'y', b'p', 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), MediaProbe::default());
        // A file of nothing but empty boxes ends after the hop limit, not after the file.
        let empties: Vec<u8> = (0..10_000).flat_map(|_| mp4_box(b"free", b"")).collect();
        assert_eq!(probed("mp4", &empties), MediaProbe::default());
        assert_eq!(probed("webm", &good), MediaProbe::default(), "only MP4-family and WAV headers are read");
        assert_eq!(probed("wav", b"RIFF\x04\0\0\0WAVE"), MediaProbe::default());
    }

    fn wav(byte_rate: u32, data_len: u32, said_len: u32) -> Vec<u8> {
        let mut out = b"RIFF\0\0\0\0WAVE".to_vec();
        out.extend_from_slice(b"LIST\x03\0\0\0abc\0");
        out.extend_from_slice(b"fmt \x10\0\0\0\x01\0\x02\0\x44\xac\0\0");
        out.extend_from_slice(&byte_rate.to_le_bytes());
        out.extend_from_slice(&[4, 0, 16, 0]);
        out.extend_from_slice(b"data");
        out.extend_from_slice(&said_len.to_le_bytes());
        out.extend(std::iter::repeat(0u8).take(data_len as usize));
        out
    }

    #[test]
    fn wav_header_gives_length() {
        assert_eq!(probed("wav", &wav(8000, 12_000, 12_000)).duration_ms, Some(1500));
        assert_eq!(probed("wav", &wav(8000, 12_000, u32::MAX)).duration_ms, Some(1500), "a streamed WAV: what is in the file counts");
        assert_eq!(probed("wav", &wav(0, 100, 100)), MediaProbe::default());
    }

    #[test]
    fn description_line() {
        let mp4 = media_type_for_ext("mp4").unwrap();
        let p = MediaProbe { duration_ms: Some(10_042), width: Some(960), height: Some(540) };
        assert_eq!(describe(&mp4, 2_700_000, &p), "MP4 video, 2.6 MiB, 0:10, 960x540");
        assert_eq!(describe(&media_type_for_ext("ogg").unwrap(), 900, &MediaProbe::default()), "Ogg audio, 900 B");
        assert_eq!(describe(&media_type_for_ext("mp3").unwrap(), 2048, &MediaProbe { duration_ms: Some(3_723_400), width: Some(1), height: Some(1) }), "MP3 audio, 2 KiB, 1:02:03");
        assert_eq!(format_duration(59_600), "1:00");
        assert_eq!(etag_for(255, Some(std::time::UNIX_EPOCH + std::time::Duration::from_nanos(16))), "\"ff-10\"");
    }
}
