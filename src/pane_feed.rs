//! The console pane feed (#534, API contract rev 4, sections 11-13): which panes and which text a client asked
//! for, and the line deltas that `/api/panes/stream` sends in place of whole panes.
//!
//! Everything here is pure: the server reads and redacts the rows, and this module decides what goes on the wire.

use serde_json::{json, Value};

/// Which text of a pane the client renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    Ansi,
    Plain,
    Both,
}

impl Form {
    /// `form=`: missing means both; anything else but `ansi`, `plain` or `both` is refused.
    pub fn parse(v: Option<&str>) -> Result<Form, &'static str> {
        match v {
            None | Some("both") => Ok(Form::Both),
            Some("ansi") => Ok(Form::Ansi),
            Some("plain") => Ok(Form::Plain),
            Some(_) => Err("form must be ansi, plain or both"),
        }
    }
    pub fn ansi(self) -> bool {
        self != Form::Plain
    }
    pub fn plain(self) -> bool {
        self != Form::Ansi
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Form::Ansi => "ansi",
            Form::Plain => "plain",
            Form::Both => "both",
        }
    }
}

pub const MAX_PEERS: usize = 16;
/// `/api/panes/stream` closes after this many passes in a row that could not read the panes (about 6 s), so the page
/// gets an error it can act on instead of keepalives.
pub const MAX_FAILED_PASSES: u32 = 5;
pub const MAX_PEER_ID_LEN: usize = 64;

/// `peers=`: 1 to 16 ids separated by commas, each 1-64 of `A-Z a-z 0-9 _ . -`. Returned sorted, without repeats.
pub fn parse_peers(v: &str) -> Result<Vec<String>, &'static str> {
    const BAD: &str = "peers must be 1 to 16 coordinator ids separated by commas";
    let mut out: Vec<String> = Vec::new();
    for id in v.split(',') {
        let ok = !id.is_empty()
            && id.len() <= MAX_PEER_ID_LEN
            && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
        if !ok {
            return Err(BAD);
        }
        out.push(id.to_string());
    }
    out.sort();
    out.dedup();
    if out.is_empty() || out.len() > MAX_PEERS {
        return Err(BAD);
    }
    Ok(out)
}

/// One pane as the feed last sent it (or is about to send it): already redacted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaneText {
    pub content_hash: String,
    pub width: i64,
    pub height: i64,
    pub updated_at: String,
    pub ansi: String,
    pub plain: String,
}

impl PaneText {
    /// Would the page draw anything different? (`updated_at` alone is sent as `panes_meta`.)
    pub fn same_screen(&self, content_hash: &str, width: i64, height: i64) -> bool {
        self.content_hash == content_hash && self.width == width && self.height == height
    }
}

/// One edit: at `start` in the OLD line array, remove `delete` lines and put `insert` there.
pub type LineOp<'a> = (usize, usize, Vec<&'a str>);

/// Above this many cells (old lines x new lines, after the common first and last lines are skipped) the middle is
/// sent as one edit instead of being compared line by line. Panes are a few hundred lines; this is 1000 x 1000.
const MAX_LCS_CELLS: usize = 1_000_000;

/// The edits that turn `old` into `new`, both split on `\n`: ascending, not overlapping, in old positions.
/// Common first and last lines are skipped, and what is left is compared by longest common subsequence, so a
/// screen whose spinner and status line changed is two one-line edits, and output that scrolled is a few lines
/// removed at the top and a few added at the bottom. Measured on live panes: about 0.5 KB per changed pane against
/// 12 KB whole (#534).
pub fn line_ops<'a>(old: &str, new: &'a str) -> Vec<LineOp<'a>> {
    let o: Vec<&str> = old.split('\n').collect();
    let n: Vec<&'a str> = new.split('\n').collect();
    let mut p = 0;
    while p < o.len() && p < n.len() && o[p] == n[p] {
        p += 1;
    }
    let mut s = 0;
    while s < o.len() - p && s < n.len() - p && o[o.len() - 1 - s] == n[n.len() - 1 - s] {
        s += 1;
    }
    let (om, nm) = (&o[p..o.len() - s], &n[p..n.len() - s]);
    let (a, b) = (om.len(), nm.len());
    if a == 0 && b == 0 {
        return Vec::new();
    }
    if a == 0 || b == 0 || a.saturating_mul(b) > MAX_LCS_CELLS {
        return vec![(p, a, nm.to_vec())];
    }
    // lcs[i * w + j]: the longest common subsequence of om[i..] and nm[j..].
    let w = b + 1;
    let mut lcs = vec![0u32; (a + 1) * w];
    for i in (0..a).rev() {
        for j in (0..b).rev() {
            lcs[i * w + j] = if om[i] == nm[j] {
                lcs[(i + 1) * w + j + 1] + 1
            } else {
                lcs[(i + 1) * w + j].max(lcs[i * w + j + 1])
            };
        }
    }
    let mut ops = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a || j < b {
        if i < a && j < b && om[i] == nm[j] {
            i += 1;
            j += 1;
            continue;
        }
        // One edit: every old line removed and every new line added until the next line the two share.
        let (si, sj) = (i, j);
        while (i < a || j < b) && !(i < a && j < b && om[i] == nm[j]) {
            if j >= b || (i < a && lcs[(i + 1) * w + j] >= lcs[i * w + j + 1]) {
                i += 1;
            } else {
                j += 1;
            }
        }
        ops.push((p + si, i - si, nm[sj..j].to_vec()));
    }
    ops
}

/// What the page does with the edits (contract section 12): from the last to the first. Used by the tests here, and
/// it is the reference for the page's own code.
pub fn apply_line_ops(old: &str, ops: &[LineOp<'_>]) -> String {
    let mut lines: Vec<&str> = old.split('\n').collect();
    for (start, delete, insert) in ops.iter().rev() {
        lines.splice(*start..*start + *delete, insert.iter().copied());
    }
    lines.join("\n")
}

/// `{ "ops": [[start, delete, [lines]]], "lines": n, "units": u }` for one form's text.
fn form_delta(old: &str, new: &str) -> Value {
    let ops: Vec<Value> = line_ops(old, new).into_iter().map(|(s, d, ins)| json!([s, d, ins])).collect();
    json!({
        "ops": ops,
        "lines": new.split('\n').count(),
        "units": new.encode_utf16().count(),
    })
}

fn whole_event(peer: &str, cur: &PaneText, form: Form, redaction_rev: &str) -> String {
    let mut v = json!({
        "peer_id": peer,
        "redaction_rev": redaction_rev,
        "width": cur.width,
        "height": cur.height,
        "content_hash": cur.content_hash,
        "updated_at": cur.updated_at,
    });
    if form.ansi() {
        v["ansi_content"] = json!(cur.ansi);
    }
    if form.plain() {
        v["plain_content"] = json!(cur.plain);
    }
    v.to_string()
}

/// The event for one pane: `("pane", whole)` when there is nothing to build on (`prev` is `None`: the first send, or
/// the redaction set changed) or when the delta would not be smaller; otherwise `("pane_delta", edits)`.
pub fn event(peer: &str, prev: Option<&PaneText>, cur: &PaneText, form: Form, redaction_rev: &str) -> (&'static str, String) {
    let whole = whole_event(peer, cur, form, redaction_rev);
    let Some(prev) = prev else {
        return ("pane", whole);
    };
    let mut v = json!({
        "peer_id": peer,
        "base_hash": prev.content_hash,
        "content_hash": cur.content_hash,
        "redaction_rev": redaction_rev,
        "width": cur.width,
        "height": cur.height,
        "updated_at": cur.updated_at,
    });
    if form.ansi() {
        v["ansi"] = form_delta(&prev.ansi, &cur.ansi);
    }
    if form.plain() {
        v["plain"] = form_delta(&prev.plain, &cur.plain);
    }
    let delta = v.to_string();
    if delta.len() < whole.len() {
        ("pane_delta", delta)
    } else {
        ("pane", whole)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pane(hash: &str, ansi: &str, plain: &str) -> PaneText {
        PaneText {
            content_hash: hash.to_string(),
            width: 80,
            height: 50,
            updated_at: "2026-12-09T05:00:00Z".to_string(),
            ansi: ansi.to_string(),
            plain: plain.to_string(),
        }
    }

    #[test]
    fn test_534_form_and_peers_parse() {
        assert_eq!(Form::parse(None), Ok(Form::Both));
        assert_eq!(Form::parse(Some("both")), Ok(Form::Both));
        assert_eq!(Form::parse(Some("ansi")), Ok(Form::Ansi));
        assert_eq!(Form::parse(Some("plain")), Ok(Form::Plain));
        assert!(Form::parse(Some("")).is_err() && Form::parse(Some("ANSI")).is_err() && Form::parse(Some("raw")).is_err());
        assert!(Form::Ansi.ansi() && !Form::Ansi.plain() && Form::Both.ansi() && Form::Both.plain() && !Form::Plain.ansi());
        for f in [Form::Ansi, Form::Plain, Form::Both] {
            assert_eq!(Form::parse(Some(f.as_str())), Ok(f));
        }

        assert_eq!(parse_peers("claude,agy,claude").unwrap(), vec!["agy".to_string(), "claude".to_string()]);
        assert_eq!(parse_peers("a.b-c_9").unwrap(), vec!["a.b-c_9".to_string()]);
        for bad in ["", ",", "agy,", ",agy", "a b", "a/b", "a%2Cb", "é", "a'--", "../x/y"] {
            assert!(parse_peers(bad).is_err(), "{bad:?} must be refused");
        }
        assert!(parse_peers(&"x".repeat(MAX_PEER_ID_LEN)).is_ok());
        assert!(parse_peers(&"x".repeat(MAX_PEER_ID_LEN + 1)).is_err());
        let many = |n: usize| (0..n).map(|i| format!("p{i}")).collect::<Vec<_>>().join(",");
        assert_eq!(parse_peers(&many(MAX_PEERS)).unwrap().len(), MAX_PEERS);
        assert!(parse_peers(&many(MAX_PEERS + 1)).is_err());
    }

    #[test]
    fn test_534_line_ops_rebuild_the_new_text_exactly() {
        let cases: &[(&str, &str)] = &[
            ("", ""),
            ("a", "a"),
            ("", "a\nb"),
            ("a\nb", ""),
            ("a\nb\nc", "a\nB\nc"),
            ("a\nb\nc\nd\ne", "a\nB\nc\nD\ne"),
            ("a\nb\nc\nd\ne", "A\nb\nc\nd\nE"),
            ("a\nb\nc", "a\nb\nc\nd"),
            ("a\nb\nc\nd", "b\nc\nd"),
            ("a\nb\nc\n", "a\nx\ny\nz\nc\n"),
            ("a\na\na", "a\na"),
            ("a\na", "a\na\na"),
            ("x\ny", "p\nq\nr"),
            ("line\n\n\n", "line\n\n"),
            ("spin ⠋ 1s\nstatus 41%", "spin ⠙ 2s\nstatus 41%"),
        ];
        for (old, new) in cases {
            let ops = line_ops(old, new);
            assert_eq!(&apply_line_ops(old, &ops), new, "{old:?} -> {new:?} via {ops:?}");
            // Ascending, not overlapping, inside the old text.
            let mut end = 0;
            for (start, delete, _) in &ops {
                assert!(*start >= end && start + delete <= old.split('\n').count(), "{ops:?}");
                end = start + delete;
            }
            assert_eq!(ops.is_empty(), old == new);
        }
        // A screen where two far-apart lines changed is two one-line edits, not the lines between them.
        let old = (0..50).map(|i| format!("row {i}")).collect::<Vec<_>>().join("\n");
        let new = old.replace("row 3\n", "row three\n").replace("row 47\n", "row forty-seven\n");
        assert_eq!(line_ops(&old, &new), vec![(3, 1, vec!["row three"]), (47, 1, vec!["row forty-seven"])]);
        // New output at the end: one edit that adds it.
        let longer = format!("{old}\nrow 50");
        assert_eq!(line_ops(&old, &longer), vec![(50, 0, vec!["row 50"])]);
        // Output that scrolled at a fixed height, with a spinner change in the middle: two lines leave at the top, one
        // line changes, two arrive at the bottom. Nothing else is sent.
        let rows: Vec<String> = (0..50).map(|i| format!("row {i}")).collect();
        let mut after: Vec<String> = rows[2..].to_vec();
        after[20] = "row 22 spinning".to_string();
        after.push("out a".to_string());
        after.push("out b".to_string());
        let after = after.join("\n");
        let ops = line_ops(&old, &after);
        assert_eq!(ops, vec![(0, 2, vec![]), (22, 1, vec!["row 22 spinning"]), (50, 0, vec!["out a", "out b"])]);
        assert_eq!(apply_line_ops(&old, &ops), after);
        // Too large to compare line by line: the middle goes as one edit, and still rebuilds the text.
        let big_old = (0..1100).map(|i| format!("o{i}")).collect::<Vec<_>>().join("\n");
        let big_new = format!("same\n{}\nsame", (0..1100).map(|i| format!("n{i}")).collect::<Vec<_>>().join("\n"));
        let big = line_ops(&format!("same\n{big_old}\nsame"), &big_new);
        assert_eq!((big.len(), big[0].0, big[0].1, big[0].2.len()), (1, 1, 1100, 1100));
        assert_eq!(apply_line_ops(&format!("same\n{big_old}\nsame"), &big), big_new);
    }

    #[test]
    fn test_534_event_is_whole_first_then_a_smaller_delta() {
        let body = (0..40).map(|i| format!("\u{1b}[32mrow {i}\u{1b}[0m")).collect::<Vec<_>>().join("\n");
        let plain = (0..40).map(|i| format!("row {i}")).collect::<Vec<_>>().join("\n");
        let a = pane("h1", &body, &plain);
        let (name, data) = event("agy", None, &a, Form::Ansi, "rev1");
        assert_eq!(name, "pane");
        let v: Value = serde_json::from_str(&data).unwrap();
        assert_eq!(v["peer_id"], "agy");
        assert_eq!(v["ansi_content"].as_str(), Some(body.as_str()));
        assert!(v.get("plain_content").is_none(), "only the asked form's text is sent");
        assert_eq!((v["width"].as_i64(), v["height"].as_i64()), (Some(80), Some(50)));
        assert_eq!(v["content_hash"], "h1");
        assert_eq!(v["redaction_rev"], "rev1");

        let mut b = pane("h2", &body.replace("row 39", "row 39 ✻ working… 😀"), &plain.replace("row 39", "row 39 ✻ working… 😀"));
        b.updated_at = "2026-12-09T05:00:04Z".to_string();
        for form in [Form::Ansi, Form::Plain, Form::Both] {
            let (name, data) = event("agy", Some(&a), &b, form, "rev1");
            assert_eq!(name, "pane_delta");
            assert!(data.len() < 400, "one changed line stays small: {} bytes", data.len());
            let v: Value = serde_json::from_str(&data).unwrap();
            assert_eq!((v["base_hash"].as_str(), v["content_hash"].as_str()), (Some("h1"), Some("h2")));
            assert_eq!(v["updated_at"], "2026-12-09T05:00:04Z");
            assert_eq!(v.get("ansi").is_some(), form.ansi());
            assert_eq!(v.get("plain").is_some(), form.plain());
            for (key, old, new) in [("ansi", &a.ansi, &b.ansi), ("plain", &a.plain, &b.plain)] {
                let Some(d) = v.get(key) else { continue };
                let ops: Vec<(usize, usize, Vec<String>)> = serde_json::from_value(d["ops"].clone()).unwrap();
                let ops: Vec<LineOp<'_>> = ops.iter().map(|(s, n, ins)| (*s, *n, ins.iter().map(String::as_str).collect())).collect();
                assert_eq!(&apply_line_ops(old, &ops), new);
                assert_eq!(d["lines"].as_u64(), Some(40));
                // JavaScript's string.length: the emoji is two units, the other added characters one each.
                assert_eq!(d["units"].as_u64(), Some(new.encode_utf16().count() as u64));
                assert_eq!(new.encode_utf16().count(), new.chars().count() + 1);
            }
        }
        // Only the size changed: a delta with no edits.
        let mut c = b.clone();
        c.width = 120;
        let (name, data) = event("agy", Some(&b), &c, Form::Both, "rev1");
        let v: Value = serde_json::from_str(&data).unwrap();
        assert_eq!(name, "pane_delta");
        assert_eq!((v["ansi"]["ops"].clone(), v["plain"]["ops"].clone(), v["width"].as_i64()), (json!([]), json!([]), Some(120)));
        // Everything changed: the whole pane is smaller than its delta, so the whole pane is sent.
        let d = pane("h3", "x\ny\nz", "x\ny\nz");
        let e = pane("h4", "1\n2\n3\n4", "1\n2\n3\n4");
        assert_eq!(event("agy", Some(&d), &e, Form::Both, "rev1").0, "pane");
        assert!(d.same_screen("h3", 80, 50) && !d.same_screen("h4", 80, 50) && !d.same_screen("h3", 81, 50) && !d.same_screen("h3", 80, 51));
    }
}
