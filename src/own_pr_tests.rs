//! Made-up GitHub data and a private test database only. A wrong result says "WRONGLY HIDDEN" or
//! "WRONGLY NEW", so a removed check can be told apart from any other failure.
use super::*;
use crate::db::open_db;
use crate::github_intake::{self as intake, poll_with, PollReport};
use crate::merge;
use serde_json::json;
use std::cell::RefCell;
use tempfile::{tempdir, TempDir};

const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";
const OTHER_HEAD: &str = "89abcdef0123456789abcdef0123456789abcdef";
const CREATED: &str = "2026-12-01T03:00:00Z";
const CLOSED: &str = "2026-12-01T03:00:05Z";
/// The status write saves this time, and its event is saved a second later.
const SAVED: &str = "2026-12-01T03:00:29Z";
const LANDED: &str = "2026-12-01T03:00:30Z";
const POLL1: &str = "2026-12-01T03:10:00Z";
const POLL2: &str = "2026-12-01T03:40:00Z";
const TITLE: &str = "Example landing";
const BODY: &str = "Line one\nLine two\n";

thread_local! {
    /// Called once for each event row that the history scan reads on this thread.
    static DURING_SCAN: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}
pub(super) fn during_scan() {
    DURING_SCAN.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

fn at(text: &str) -> DateTime<Utc> {
    instant(text).unwrap()
}
fn config() -> GithubConfig {
    GithubConfig {
        repo: Some("demo/project".into()),
        watch_repos: vec!["demo/project".into(), "demo/other".into()],
        intake_owner_ids: vec![42],
        intake_owner_logins: vec!["owner".into()],
        ..Default::default()
    }
}
/// A program from before this change: it polls, but knows nothing about own PRs.
fn old_program() -> GithubConfig {
    GithubConfig { repo: None, ..config() }
}
fn row(number: i64) -> Value {
    json!({"id": number * 10, "node_id": format!("N{number}"), "number": number,
        "user": {"id": 42, "login": "owner"}, "title": TITLE, "body": BODY,
        "html_url": format!("https://github.com/demo/project/pull/{number}"),
        "state": "closed", "created_at": CREATED, "updated_at": CLOSED, "closed_at": CLOSED,
        "labels": [], "assignees": [], "milestone": null, "locked": false, "draft": false,
        "pull_request": {"merged_at": CLOSED}})
}
fn record(number: i64) -> LandingRecord {
    LandingRecord {
        v: 1,
        repo: "demo/project".into(),
        pr: number,
        head_sha: HEAD.into(),
        created_at: CREATED.into(),
        title_sha256: sha256_hex(TITLE),
        body_sha256: sha256_hex(BODY),
    }
}
fn db() -> (TempDir, Connection) {
    let dir = tempdir().unwrap();
    let mut c = open_db(&dir.path().join("test.db")).unwrap();
    poll(&mut c, &config(), "2026-12-01T02:00:00Z", &[]); // the first poll saves the starting ID
    (dir, c)
}
fn poll_repo(c: &mut Connection, cfg: &GithubConfig, t: &str, repo: &str, rows: &[Value]) -> PollReport {
    let wanted = format!("repos/{repo}/issues?");
    let report = poll_with(c, cfg, at(t), |endpoint| {
        Ok(if endpoint.starts_with(&wanted) { rows.to_vec() } else { vec![] })
    })
    .unwrap();
    assert!(report.failures.is_empty(), "poll failed: {:?}", report.failures);
    report
}
fn poll(c: &mut Connection, cfg: &GithubConfig, t: &str, rows: &[Value]) {
    let report = poll_repo(c, cfg, t, "demo/project", rows);
    assert!(report.warnings.is_empty(), "poll warned: {:?}", report.warnings);
}
/// Queues and lands one merge. Both times are set, so no test depends on the real clock.
fn land_as(
    c: &Connection,
    number: i64,
    head: &str,
    rec: Option<&LandingRecord>,
    saved_at: &str,
    event_at: &str,
) -> i64 {
    let m = merge::enqueue_merge(c, None, "work/x", "dev", Some(head), "claude", "s", None).unwrap();
    merge::set_merge_status_with_record(c, m.id, "merged", "agy", None, Some(head), Some(number), rec)
        .unwrap();
    set_times(c, m.id, saved_at, event_at);
    m.id
}
/// Moves the last status write and its event, as if they had been saved at these times.
fn set_times(c: &Connection, merge_id: i64, saved_at: &str, event_at: &str) {
    c.execute("UPDATE merges SET updated_at=?1 WHERE id=?2", params![saved_at, merge_id]).unwrap();
    c.execute(
        "UPDATE events SET created_at=?1,details_json=json_set(details_json,'$.row_updated_at',?2)
         WHERE id=(SELECT MAX(id) FROM events)",
        params![event_at, saved_at],
    )
    .unwrap();
}
fn land(c: &Connection, number: i64) -> i64 {
    land_as(c, number, HEAD, Some(&record(number)), SAVED, LANDED)
}
fn is_new(c: &Connection, remote: i64) -> bool {
    c.query_row(
        "SELECT read_revision IS NULL OR read_revision<>revision FROM gh_intake WHERE remote_id=?1",
        [format!("id:{remote}")],
        |r| r.get(0),
    )
    .unwrap()
}
#[track_caller]
fn assert_seen(c: &Connection, number: i64, case: &str) {
    assert!(!is_new(c, number * 10), "WRONGLY NEW: {case}");
}
#[track_caller]
fn assert_new(c: &Connection, number: i64, case: &str) {
    assert!(is_new(c, number * 10), "WRONGLY HIDDEN: {case}");
}
fn observations(c: &Connection) -> usize {
    observation_keys(c).unwrap().len()
}
fn state(c: &Connection) -> State {
    State::parse(&meta(c, STATE_KEY).unwrap().unwrap()).unwrap()
}

/// One landing with one thing changed, run in both orders.
struct Case {
    row: Value,
    record: Option<LandingRecord>,
    head: &'static str,
    saved_at: &'static str,
    event_at: &'static str,
    /// Run after the landing: `{m}` is the merge ID.
    sql: &'static str,
}
fn run(case: &str, seen: bool, change: impl Fn(&mut Case)) {
    for poll_first in [true, false] {
        let mut k = Case {
            row: row(101),
            record: Some(record(101)),
            head: HEAD,
            saved_at: SAVED,
            event_at: LANDED,
            sql: "",
        };
        change(&mut k);
        let (_dir, mut c) = db();
        if poll_first {
            poll(&mut c, &config(), POLL1, &[k.row.clone()]);
            assert_new(&c, 101, &format!("{case}: before the landing was saved"));
        }
        let merge_id = land_as(&c, 101, k.head, k.record.as_ref(), k.saved_at, k.event_at);
        c.execute_batch(&k.sql.replace("{m}", &merge_id.to_string())).unwrap();
        let rows = if poll_first { vec![] } else { vec![k.row.clone()] };
        poll(&mut c, &config(), POLL2, &rows);
        let name = format!("{case} (poll first: {poll_first})");
        if seen {
            assert_seen(&c, 101, &name);
        } else {
            assert_new(&c, 101, &name);
        }
    }
}

#[test]
fn own_landing_is_seen_in_either_order_and_every_view_agrees() {
    run("a normal landing", true, |_| {});
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    assert_eq!(intake::counts(&c).unwrap().owner_unread, 1);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[]);
    assert_seen(&c, 101, "every view");
    let n = intake::counts(&c).unwrap();
    assert_eq!((n.unread, n.owner_unread, n.contributor_unread), (0, 0, 0));
    let tile = intake::tile_counts(&c).unwrap();
    assert_eq!((tile.unread, tile.owner_unread, tile.mine_only_unread), (0, 0, 0));
    assert!(intake::list(&c, None, true, 10, 0).unwrap().is_empty());
    let threads = |unread| {
        intake::thread_list_payload(&c, &config(), None, unread, "activity_desc", 10, 0, Default::default()).unwrap()
    };
    assert_eq!(threads(true)["total"], 0);
    let all = threads(false);
    assert_eq!((&all["total"], &all["threads"][0]["unread_count"]), (&json!(1), &json!(0)));
    assert_eq!(all["facets"]["activity"]["new"], 0);
    assert_eq!(all["facets"]["activity"]["seen"], 1);
}

#[test]
fn legacy_bridge_cannot_acknowledge_a_retired_exact_receipt() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    // This fixture isolates precedence, not receipt authentication. The old
    // bridge has valid landing evidence, but a retired exact operation is known.
    c.execute("INSERT INTO gh_pr_receipts(repo,number,remote_id,revision,updated_at,lower_at,operation,consumed)
        VALUES('demo/project',101,'id:1010','superseded',?1,?1,'create',2)", [CLOSED]).unwrap();
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[]);
    assert_new(&c, 101, "legacy evidence cannot override retired exact receipt");
}

#[test]
fn poll_at_every_point_of_the_landing() {
    let (_dir, mut c) = db();
    let mut open = row(101);
    open["state"] = json!("open");
    open["updated_at"] = json!(CREATED);
    open["closed_at"] = Value::Null;
    open["pull_request"]["merged_at"] = Value::Null;
    poll(&mut c, &config(), "2026-12-01T03:00:02Z", &[open]);
    assert_new(&c, 101, "created, still open");
    let m = merge::enqueue_merge(&c, None, "b", "dev", Some(HEAD), "claude", "s", None).unwrap();
    poll(&mut c, &config(), "2026-12-01T03:00:08Z", &[row(101)]);
    assert_new(&c, 101, "closed, merge queued");
    merge::claim_merge(&c, m.id, "agy").unwrap();
    poll(&mut c, &config(), "2026-12-01T03:00:20Z", &[row(101)]);
    assert_new(&c, 101, "closed, merge claimed");
    // The status is saved, but the process stopped before its event was.
    merge::set_merge_status_with_record(
        &c, m.id, "merged", "agy", None, Some(HEAD), Some(101), Some(&record(101)),
    )
    .unwrap();
    let last = "(SELECT MAX(id) FROM events)";
    c.execute_batch(&format!(
        "CREATE TABLE held AS SELECT * FROM events WHERE id={last}; DELETE FROM events WHERE id={last};"
    ))
    .unwrap();
    poll(&mut c, &config(), "2026-12-01T03:00:40Z", &[row(101)]);
    assert_new(&c, 101, "merged, event not saved");
    c.execute_batch(&format!(
        "UPDATE held SET created_at='{LANDED}',
             details_json=json_set(details_json,'$.row_updated_at','{SAVED}');
         INSERT INTO events SELECT * FROM held;
         UPDATE merges SET updated_at='{SAVED}';"
    ))
    .unwrap();
    poll(&mut c, &config(), POLL2, &[]);
    assert_seen(&c, 101, "merged, event saved, PR not returned again");
}

#[test]
fn entry_must_be_our_closed_merged_pr() {
    run("another account", false, |k| k.row["user"]["id"] = json!(17));
    run("no account ID, our login", false, |k| k.row["user"]["id"] = Value::Null);
    run("still open", false, |k| k.row["state"] = json!("open"));
    run("closed without merging", false, |k| k.row["pull_request"]["merged_at"] = Value::Null);
    run("an issue", false, |k| {
        k.row.as_object_mut().unwrap().remove("pull_request");
    });
    // No configured account IDs: the login alone is not proof.
    let (_dir, mut c) = db();
    let cfg = GithubConfig { intake_owner_ids: vec![], ..config() };
    poll(&mut c, &cfg, POLL1, &[row(101)]);
    land(&c, 101);
    poll(&mut c, &cfg, POLL2, &[]);
    assert_new(&c, 101, "login only");
}

#[test]
fn same_number_in_another_repo_stays_new() {
    let (_dir, mut c) = db();
    land(&c, 101);
    let other = poll_repo(&mut c, &config(), POLL1, "demo/other", &[row(101)]);
    assert!(other.warnings.is_empty());
    poll(&mut c, &config(), POLL2, &[]);
    assert_new(&c, 101, "same number in another repo");
    run("the record is for another repo", false, |k| {
        k.record.as_mut().unwrap().repo = "demo/other".into()
    });
}

#[test]
fn merge_row_must_be_the_only_match_and_merged() {
    run("no PR number", false, |k| k.sql = "UPDATE merges SET gh_pr_number=NULL WHERE id={m}");
    run("wrong PR number", false, |k| k.sql = "UPDATE merges SET gh_pr_number=102 WHERE id={m}");
    run("no SHA on the merge", false, |k| k.sql = "UPDATE merges SET head_sha=NULL WHERE id={m}");
    run("two merges with the number", false, |k| {
        k.sql = "INSERT INTO merges(branch,submitted_by,status,gh_pr_number,created_at,updated_at)
                 VALUES('z','agy','rejected',101,'x','x')"
    });
    for status in merge::VALID_MERGE_STATUSES.iter().filter(|s| **s != "merged") {
        let sql: &'static str =
            Box::leak(format!("UPDATE merges SET status='{status}' WHERE id={{m}}").into_boxed_str());
        run(&format!("merge status {status}"), false, |k| k.sql = sql);
    }
    run("changes to other merge fields at the same time", true, |k| {
        k.sql = "UPDATE merges SET reviewer_peer='codex',note='n' WHERE id={m}"
    });
    run("the merge row changed after the event", false, |k| {
        k.sql = "UPDATE merges SET reviewer_peer='codex',updated_at='2026-12-01T03:00:31Z' WHERE id={m}"
    });
    run("the merge row has an earlier time", false, |k| {
        k.sql = "UPDATE merges SET updated_at='2026-12-01T03:00:28Z' WHERE id={m}"
    });
    run("the event has no row time", false, |k| {
        k.sql = "UPDATE events SET details_json=json_remove(details_json,'$.row_updated_at')"
    });
    run("an invalid time on the merge row", false, |k| {
        k.sql = "UPDATE merges SET updated_at='soon' WHERE id={m}"
    });
    // The number was moved to a different PR with the same text and times.
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(102)]);
    land_as(&c, 102, HEAD, Some(&record(101)), SAVED, LANDED);
    poll(&mut c, &config(), POLL2, &[]);
    assert_new(&c, 102, "a reused PR number");
}

#[test]
fn event_must_be_the_only_merged_event_and_the_latest() {
    run("no record", false, |k| k.record = None);
    run("no event", false, |k| k.sql = "DELETE FROM events WHERE kind='merge.status'");
    run("two merged events", false, |k| {
        k.sql = "INSERT INTO events(kind,actor,summary,details_json,created_at)
                 SELECT kind,actor,summary,details_json,created_at FROM events WHERE kind='merge.status'"
    });
    run("a later status event", false, |k| {
        k.sql = "INSERT INTO events(kind,actor,summary,details_json,created_at)
                 VALUES('merge.status','agy','s','{\"merge_id\":{m},\"status\":\"rejected\"}','2026-12-01T03:01:00Z')"
    });
    run("a later unreadable status event", false, |k| {
        k.sql = "INSERT INTO events(kind,actor,summary,details_json,created_at)
                 VALUES('merge.status','agy','s',NULL,'2026-12-01T03:01:00Z')"
    });
    run("an unreadable event from before this merge was queued", true, |k| {
        k.sql = "INSERT INTO events(id,kind,actor,summary,details_json,created_at)
                 VALUES(-1,'merge.status','agy','s','not json','2026-11-01T00:00:00Z')"
    });
    run("no enqueue event", false, |k| k.sql = "DELETE FROM events WHERE kind='merge.enqueue'");
    run("two enqueue events", false, |k| {
        k.sql = "INSERT INTO events(id,kind,actor,summary,details_json,created_at)
                 SELECT -1,kind,actor,summary,details_json,created_at FROM events WHERE kind='merge.enqueue'"
    });
    run("the event has no SHA", false, |k| {
        k.sql = "UPDATE events SET details_json=json_set(details_json,'$.head_sha',NULL) WHERE kind='merge.status'"
    });
    run("the record has another SHA", false, |k| {
        k.record.as_mut().unwrap().head_sha = OTHER_HEAD.into()
    });
    run("the landing used another SHA", false, |k| k.head = OTHER_HEAD);
    run("an unknown field in the saved record", false, |k| {
        k.sql = "UPDATE events SET details_json=json_set(details_json,'$.landing_record.x',1) WHERE kind='merge.status'"
    });
    run("an unknown record version", false, |k| {
        k.sql = "UPDATE events SET details_json=json_set(details_json,'$.landing_record.v',2) WHERE kind='merge.status'"
    });
}

#[test]
fn title_and_body_must_be_exactly_what_we_sent() {
    run("title edit before the merge", false, |k| k.row["title"] = json!("Example landing!"));
    for (case, body) in [
        ("body edit before the merge", json!("Line one\nLine two\nmore\n")),
        ("GitHub changed LF to CRLF", json!("Line one\r\nLine two\r\n")),
        ("GitHub removed the last newline", json!("Line one\nLine two")),
        ("GitHub added a trailing space", json!("Line one \nLine two\n")),
        ("the body was removed", Value::Null),
    ] {
        run(case, false, |k| k.row["body"] = body.clone());
    }
    run("a different Unicode form", false, |k| {
        k.record.as_mut().unwrap().title_sha256 = sha256_hex("caf\u{e9}");
        k.row["title"] = json!("cafe\u{301}");
    });
    run("a row with no body field", false, |k| {
        k.record.as_mut().unwrap().body_sha256 = sha256_hex("");
        k.row.as_object_mut().unwrap().remove("body");
    });
    run("a row with no title field", false, |k| {
        k.record.as_mut().unwrap().title_sha256 = sha256_hex("");
        k.row.as_object_mut().unwrap().remove("title");
    });
    run("an empty body that GitHub returns as null", true, |k| {
        k.record.as_mut().unwrap().body_sha256 = sha256_hex("");
        k.row["body"] = Value::Null;
    });
    // Inbound shortens longer text, so the hash of what it keeps proves nothing.
    let kept = "x".repeat(MAX_BODY_CHARS);
    run("the longest body that is kept whole", true, |k| {
        k.record.as_mut().unwrap().body_sha256 = sha256_hex(&kept);
        k.row["body"] = json!(kept);
    });
    run("a body that Inbound shortens", false, |k| {
        k.record.as_mut().unwrap().body_sha256 = sha256_hex(&kept);
        k.row["body"] = json!(format!("{kept}edit"));
    });
}

#[test]
fn github_times_must_fit_the_landing() {
    let closed_at = |k: &mut Case, t: &str| {
        for key in ["closed_at", "updated_at"] {
            k.row[key] = json!(t);
        }
        k.row["pull_request"]["merged_at"] = json!(t);
        k.saved_at = "2026-12-01T03:04:59Z";
        k.event_at = "2026-12-01T03:05:00Z";
    };
    run("closed_after_60s_is_seen", true, |k| closed_at(k, "2026-12-01T03:01:00Z"));
    run("closed_after_61s_stays_new", false, |k| closed_at(k, "2026-12-01T03:01:01Z"));
    run("an update one second after closing", false, |k| {
        k.row["updated_at"] = json!("2026-12-01T03:00:06Z")
    });
    run("merged a second before it closed", true, |k| {
        k.row["pull_request"]["merged_at"] = json!("2026-12-01T03:00:04Z")
    });
    run("merged after it closed", false, |k| {
        k.row["pull_request"]["merged_at"] = json!("2026-12-01T03:00:06Z")
    });
    run("merged before it was created", false, |k| {
        k.row["pull_request"]["merged_at"] = json!("2026-12-01T02:59:59Z")
    });
    run("no closing time", false, |k| k.row["closed_at"] = Value::Null);
    run("an invalid closing time", false, |k| k.row["closed_at"] = json!("yesterday"));
    run("an invalid merge time", false, |k| k.row["pull_request"]["merged_at"] = json!("soon"));
    run("a different creation time", false, |k| {
        k.record.as_mut().unwrap().created_at = "2026-12-01T02:59:59Z".into()
    });
}

#[test]
fn local_event_time_is_one_more_check_and_never_the_only_one() {
    let times = |saved: &'static str, event: &'static str| {
        move |k: &mut Case| {
            k.saved_at = saved;
            k.event_at = event;
        }
    };
    run("saved in the same second as closing", true, times(CLOSED, CLOSED));
    run(
        "closed between the row save and its event",
        false,
        times("2026-12-01T03:00:04Z", LANDED),
    );
    run(
        "event and row before closing (slow local clock)",
        false,
        times("2026-12-01T03:00:04Z", "2026-12-01T03:00:04Z"),
    );
    run("event before its own row", false, times(LANDED, SAVED));
    run("an invalid event time", false, times(SAVED, "soon"));
    run("an invalid row time in both places", false, times("soon", LANDED));
    let fast = "2026-12-01T09:00:00Z";
    run("a fast local clock alone", true, times(fast, fast));
    run("a fast local clock cannot hide an edit", false, |k| {
        times(fast, fast)(k);
        k.row["updated_at"] = json!("2026-12-01T03:20:00Z");
    });
}

#[test]
fn later_activity_is_new_and_comments_are_never_touched() {
    let later = "2026-12-01T03:20:00Z";
    for (case, key, value) in [
        ("title edit", "title", json!("Changed")),
        ("body edit", "body", json!("Changed")),
        ("reopened", "state", json!("open")),
        ("review or label", "labels", json!([{"name": "x"}])),
    ] {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        land(&c, 101);
        poll(&mut c, &config(), POLL2, &[]);
        assert_seen(&c, 101, case);
        let mut changed = row(101);
        changed[key] = value;
        changed["updated_at"] = json!(later);
        for t in ["2026-12-01T04:10:00Z", "2026-12-01T04:40:00Z"] {
            poll(&mut c, &config(), t, &[changed.clone()]);
            assert_new(&c, 101, &format!("{case} after the mark"));
        }
    }
    // A comment has its own entry, before or after the landing.
    let (_dir, mut c) = db();
    let comment = json!({"id": 7, "user": {"id": 42, "login": "owner"}, "body": "A made-up comment",
        "html_url": "https://github.com/demo/project/pull/101#issuecomment-7",
        "issue_url": "https://api.github.com/repos/demo/project/issues/101",
        "created_at": CLOSED, "updated_at": CLOSED});
    land(&c, 101);
    let report = poll_with(&mut c, &config(), at(POLL1), |endpoint| {
        Ok(if endpoint.starts_with("repos/demo/project/issues?") {
            vec![row(101)]
        } else if endpoint.starts_with("repos/demo/project/issues/comments?") {
            vec![comment.clone()]
        } else {
            vec![]
        })
    })
    .unwrap();
    assert!(report.failures.is_empty() && report.warnings.is_empty());
    poll(&mut c, &config(), POLL2, &[]);
    assert_seen(&c, 101, "the PR beside a comment");
    assert!(is_new(&c, 7), "WRONGLY HIDDEN: TJ's comment");
    assert_eq!(intake::counts(&c).unwrap().unread, 1);
    assert_eq!(intake::tile_counts(&c).unwrap().unread, 1);
}

#[test]
fn a_change_before_the_proof_ends_the_check() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    let mut edited = row(101);
    edited["title"] = json!("Changed");
    edited["updated_at"] = json!("2026-12-01T03:05:00Z");
    poll(&mut c, &config(), "2026-12-01T03:15:00Z", &[edited]);
    // A stale response must not bring the older revision back.
    poll(&mut c, &config(), "2026-12-01T03:16:00Z", &[row(101)]);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[row(101)]);
    assert_new(&c, 101, "edited before the landing was saved");
    assert_eq!(observations(&c), 0);
}

#[test]
fn two_revisions_in_one_second_are_ambiguous() {
    let (_dir, mut c) = db();
    let mut edited = row(101);
    edited["body"] = json!("Edited in the same second");
    poll(&mut c, &config(), POLL1, &[row(101)]);
    poll(&mut c, &config(), "2026-12-01T03:12:00Z", &[edited]);
    poll(&mut c, &config(), "2026-12-01T03:14:00Z", &[row(101)]);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[row(101)]);
    assert_new(&c, 101, "two revisions in one second");
}

#[test]
fn the_same_revision_with_another_merge_time_ends_the_check() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    let mut odd = row(101);
    odd["pull_request"]["merged_at"] = json!("2026-12-01T03:00:04Z");
    poll(&mut c, &config(), "2026-12-01T03:12:00Z", &[odd]);
    poll(&mut c, &config(), "2026-12-01T03:14:00Z", &[row(101)]);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[row(101)]);
    assert_new(&c, 101, "the merge time changed without a new revision");
}

#[test]
fn only_the_exact_current_revision_is_marked() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    land(&c, 101);
    // Change only the revision, and keep every other guard satisfied.
    c.execute("UPDATE gh_intake SET revision='newer' WHERE remote_id='id:1010'", []).unwrap();
    let start = state(&c).start_id;
    State::new(start, sequence(&c, "gh_intake_activity").unwrap()).save(&c).unwrap();
    poll(&mut c, &config(), POLL2, &[]);
    assert_new(&c, 101, "a newer revision than the one that was checked");
}

#[test]
fn a_revision_is_marked_once_and_a_read_mark_is_never_cleared() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101), row(102)]);
    let id: i64 =
        c.query_row("SELECT id FROM gh_intake WHERE remote_id='id:1020'", [], |r| r.get(0)).unwrap();
    let revision = intake::get(&c, id).unwrap().unwrap().revision;
    intake::mark_read(&mut c, id, &revision).unwrap(); // TJ read this one
    let first = land(&c, 101);
    land(&c, 102);
    poll(&mut c, &config(), POLL2, &[]);
    assert_seen(&c, 101, "first mark");
    assert_seen(&c, 102, "TJ had read it");
    assert_eq!(observations(&c), 0);
    // The proof fails later: both stay read.
    merge::set_merge_status(&c, first, "rejected", "agy", None, None, None).unwrap();
    poll(&mut c, &config(), "2026-12-01T04:10:00Z", &[row(101), row(102)]);
    assert_seen(&c, 101, "a failed proof must not clear a mark");
    assert_seen(&c, 102, "a failed proof must not clear TJ's mark");
    // Even with a good proof, this revision is never marked a second time.
    let (_dir, mut c) = db();
    land(&c, 101);
    poll(&mut c, &config(), POLL1, &[row(101)]);
    assert_seen(&c, 101, "marked in one poll");
    c.execute("UPDATE gh_intake SET read_revision=NULL", []).unwrap();
    poll(&mut c, &config(), POLL2, &[row(101)]);
    assert_new(&c, 101, "a second mark of one revision");
}

#[test]
fn restarts_repeats_and_two_polls_at_once_are_safe() {
    let (dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    let before = state(&c).start_id;
    drop(c);
    let path = dir.path().join("test.db");
    let mut c = open_db(&path).unwrap();
    poll(&mut c, &config(), "2026-12-01T03:20:00Z", &[row(101)]);
    assert_eq!((state(&c).start_id, observations(&c)), (before, 1));
    land(&c, 101);
    let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
    let polls: Vec<_> = (0..2)
        .map(|_| {
            let (gate, path) = (gate.clone(), path.clone());
            std::thread::spawn(move || {
                let mut c = open_db(&path).unwrap();
                gate.wait();
                poll(&mut c, &config(), POLL2, &[row(101), row(102)]);
            })
        })
        .collect();
    for p in polls {
        p.join().unwrap();
    }
    assert_seen(&c, 101, "two polls at once");
    assert_new(&c, 102, "a PR with no landing beside it");
    assert_eq!(state(&c).start_id, before);
    poll(&mut c, &config(), "2026-12-01T04:10:00Z", &[row(101), row(102)]);
    assert_seen(&c, 101, "repeat");
    assert_new(&c, 102, "repeat");
}

#[test]
fn a_poll_that_started_before_the_observation_waits() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL2, &[row(101)]);
    land(&c, 101);
    poll(&mut c, &config(), POLL1, &[]);
    assert_new(&c, 101, "a poll that started earlier");
    poll(&mut c, &config(), "2026-12-01T04:10:00Z", &[]);
    assert_seen(&c, 101, "the next poll");
}

#[test]
fn a_failed_mark_rolls_back_and_the_next_poll_retries() {
    for (case, trigger) in [
        ("the read mark fails", "BEFORE UPDATE OF read_revision ON gh_intake WHEN NEW.read_revision IS NOT NULL"),
        ("the last step fails", "BEFORE DELETE ON schema_meta WHEN OLD.key GLOB 'gh_own_pr_obs:*'"),
    ] {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        land(&c, 101);
        c.execute_batch(&format!(
            "CREATE TRIGGER fail {trigger} BEGIN SELECT RAISE(ABORT,'made-up failure'); END;"
        ))
        .unwrap();
        let report = poll_repo(&mut c, &config(), POLL2, "demo/project", &[]);
        assert_new(&c, 101, case);
        assert_eq!((report.warnings.len(), observations(&c)), (1, 1), "{case}");
        c.execute_batch("DROP TRIGGER fail").unwrap();
        poll(&mut c, &config(), "2026-12-01T04:10:00Z", &[]);
        assert_seen(&c, 101, case);
    }
}

fn entry_key(c: &Connection, number: i64) -> String {
    let sql = "SELECT id FROM gh_intake WHERE remote_id=?1";
    let id: i64 = c.query_row(sql, [format!("id:{}", number * 10)], |r| r.get(0)).unwrap();
    format!("{OBS_PREFIX}{id}")
}
fn labelled(number: i64) -> Value {
    let mut row = row(number);
    row["labels"] = json!([{"name": "x"}]);
    row
}

#[test]
fn a_failed_new_observation_affects_only_its_own_pr() {
    let (_dir, mut c) = db();
    let start = state(&c).start_id;
    c.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON schema_meta WHEN NEW.key='gh_own_pr_obs:1'
         BEGIN SELECT RAISE(ABORT,'made-up failure'); END;",
    )
    .unwrap();
    let report = poll_repo(&mut c, &config(), POLL1, "demo/project", &[row(101), row(102)]);
    assert_eq!((report.observations, report.warnings.len()), (2, 1));
    c.execute_batch("DROP TRIGGER fail").unwrap();
    land(&c, 101);
    land(&c, 102);
    poll(&mut c, &config(), POLL2, &[row(101), row(102)]);
    assert_new(&c, 101, "its observation was never saved");
    assert_seen(&c, 102, "another PR in the same save");
    assert_eq!(state(&c).start_id, start);
}

#[test]
fn a_failed_delete_keeps_only_that_pr_new() {
    for (case, undone) in [
        ("a failed delete, then a poll without the PR", false),
        ("a failed delete, then the label was undone", true),
    ] {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101), row(102)]);
        let start = state(&c).start_id;
        let key = entry_key(&c, 101);
        let revision = |c: &Connection| -> String {
            c.query_row("SELECT revision FROM gh_intake WHERE remote_id='id:1010'", [], |r| r.get(0)).unwrap()
        };
        let before = revision(&c);
        // Nothing can change this PR's observation: no insert, update or delete.
        c.execute_batch(&format!(
            "CREATE TRIGGER f1 BEFORE DELETE ON schema_meta WHEN OLD.key='{key}' BEGIN SELECT RAISE(ABORT,'x'); END;
             CREATE TRIGGER f2 BEFORE INSERT ON schema_meta WHEN NEW.key='{key}' BEGIN SELECT RAISE(ABORT,'x'); END;
             CREATE TRIGGER f3 BEFORE UPDATE ON schema_meta WHEN OLD.key='{key}' BEGIN SELECT RAISE(ABORT,'x'); END;"
        ))
        .unwrap();
        let rows = [labelled(101), row(102), row(103)];
        let report =
            poll_repo(&mut c, &config(), "2026-12-01T03:12:00Z", "demo/project", &rows);
        assert_eq!(report.observations, 3, "{case}");
        assert!(!report.warnings.is_empty(), "{case}");
        assert_ne!(revision(&c), before, "a label changes the expanded fingerprint");
        assert!(meta(&c, &key).unwrap().is_some(), "the old observation is still there");
        c.execute_batch("DROP TRIGGER f1; DROP TRIGGER f2; DROP TRIGGER f3;").unwrap();
        for number in [101, 102, 103] {
            land(&c, number);
        }
        let rows = if undone { vec![row(101)] } else { vec![] };
        poll(&mut c, &config(), POLL2, &rows);
        assert_new(&c, 101, case);
        assert_seen(&c, 102, "another PR that was confirmed in the same save");
        assert_seen(&c, 103, "another PR that was added in the same save");
        assert_eq!(state(&c).start_id, start);
    }
}

#[test]
fn one_failed_check_does_not_stop_the_others() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101), row(102)]);
    land(&c, 101);
    land(&c, 102);
    let key = entry_key(&c, 101);
    c.execute_batch(&format!(
        "CREATE TRIGGER fail BEFORE DELETE ON schema_meta WHEN OLD.key='{key}'
         BEGIN SELECT RAISE(ABORT,'made-up failure'); END;"
    ))
    .unwrap();
    let report = poll_repo(&mut c, &config(), POLL2, "demo/project", &[]);
    assert_eq!(report.warnings.len(), 1);
    assert_new(&c, 101, "its own check failed");
    assert_seen(&c, 102, "another PR's check failed");
}

#[test]
fn a_save_that_sqlite_rolls_back_never_moves_the_cursor() {
    let (_dir, mut c) = db();
    let cursor = |c: &Connection| -> Option<String> {
        let sql = "SELECT cursor FROM gh_intake_poll WHERE repo='demo/project' AND feed='issues'";
        c.query_row(sql, [], |r| r.get(0)).unwrap()
    };
    let before = cursor(&c);
    c.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON schema_meta WHEN NEW.key GLOB 'gh_own_pr_obs:*'
         BEGIN SELECT RAISE(ROLLBACK,'made-up failure'); END;",
    )
    .unwrap();
    let report = poll_with(&mut c, &config(), at(POLL1), |endpoint| {
        Ok(if endpoint.starts_with("repos/demo/project/issues?") { vec![row(101)] } else { vec![] })
    })
    .unwrap();
    assert_eq!(cursor(&c), before, "WRONGLY HIDDEN: the cursor moved past a rolled-back save");
    assert_eq!(report.failures.len(), 1);
    c.execute_batch("DROP TRIGGER fail").unwrap();
    poll(&mut c, &config(), POLL2, &[row(101)]);
    assert_new(&c, 101, "saved by the next poll");
}

#[test]
fn a_pr_returned_twice_in_one_poll_is_two_saves() {
    let (_dir, mut c) = db();
    c.execute_batch(
        "CREATE TRIGGER fail BEFORE DELETE ON schema_meta WHEN OLD.key='gh_own_pr_obs:1'
         BEGIN SELECT RAISE(ABORT,'made-up failure'); END;
         CREATE TRIGGER fail2 BEFORE UPDATE ON schema_meta WHEN OLD.key='gh_own_pr_obs:1'
         BEGIN SELECT RAISE(ABORT,'made-up failure'); END;",
    )
    .unwrap();
    poll_with(&mut c, &config(), at(POLL1), |endpoint| {
        Ok(if !endpoint.starts_with("repos/demo/project/issues?") {
            vec![]
        } else if endpoint.contains("&page=1&") {
            (101..=200).map(row).collect()
        } else {
            vec![labelled(101)]
        })
    })
    .unwrap();
    c.execute_batch("DROP TRIGGER fail; DROP TRIGGER fail2;").unwrap();
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[]);
    assert_new(&c, 101, "the same poll returned it twice");
}

#[test]
fn a_rollback_on_the_first_row_saves_nothing_after_it() {
    let snapshot = |c: &Connection| -> Vec<String> {
        let mut out = Vec::new();
        for sql in [
            "SELECT 'entry '||remote_id||' '||COALESCE(read_revision,'-') FROM gh_intake",
            "SELECT key||'='||value FROM schema_meta WHERE key GLOB 'gh_own_pr_*' ORDER BY key",
            "SELECT 'activity '||COUNT(*) FROM gh_intake_activity",
            "SELECT 'cursor '||cursor FROM gh_intake_poll WHERE repo='demo/project' AND feed='issues'",
        ] {
            let mut stmt = c.prepare(sql).unwrap();
            let rows = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
            out.extend(rows.map(|row| row.unwrap()));
        }
        out
    };
    // Each made-up failure undoes the whole save. Only the first row can cause the last one.
    for (case, setup, when) in [
        ("begin", "DELETE FROM schema_meta WHERE key='gh_own_pr_state';", "NEW.key='gh_own_pr_state'"),
        ("finish", "", "NEW.key='gh_own_pr_state'"),
        ("the first row", "", "NEW.key='gh_own_pr_obs:1' AND (SELECT number FROM gh_intake WHERE id=1)=101"),
    ] {
        let (_dir, mut c) = db();
        for number in [102, 103] {
            land(&c, number); // these would be marked if they were saved
        }
        c.execute_batch(&format!(
            "{setup} CREATE TRIGGER fail BEFORE INSERT ON schema_meta WHEN {when}
             BEGIN SELECT RAISE(ROLLBACK,'made-up failure'); END;"
        ))
        .unwrap();
        let before = snapshot(&c);
        let rows = [row(101), row(102), row(103)];
        let report = poll_with(&mut c, &config(), at(POLL1), |endpoint| {
            let issues = endpoint.starts_with("repos/demo/project/issues?");
            // The other feeds would save their own state, so they fail first in this test.
            if issues { Ok(rows.to_vec()) } else { bail!("not used here") }
        })
        .unwrap();
        assert!(snapshot(&c) == before, "WRONGLY SAVED: something after a rollback in {case}");
        assert!(report.failures.iter().any(|f| f.contains("rolled back")), "{case}");
    }
}

#[test]
fn a_proven_pr_first_seen_on_page_two_is_marked_in_that_poll() {
    let (_dir, mut c) = db();
    land(&c, 101);
    let report = poll_with(&mut c, &config(), at(POLL1), |endpoint| {
        Ok(if !endpoint.starts_with("repos/demo/project/issues?") {
            vec![]
        } else if endpoint.contains("&page=1&") {
            (201..=300).map(row).collect()
        } else {
            vec![row(101)]
        })
    })
    .unwrap();
    assert!(report.failures.is_empty() && report.warnings.is_empty());
    assert_seen(&c, 101, "first seen on page 2, in that poll");
    assert_new(&c, 201, "page 1, with no landing");
}

#[test]
fn the_history_is_read_only_for_pending_prs_with_a_matching_merge() {
    let (_dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101), row(102)]);
    land(&c, 999); // a merge that matches no pending PR
    let rows = on_scan_row(0, || {});
    poll(&mut c, &config(), "2026-12-01T03:20:00Z", &[]);
    assert_eq!(rows.get(), 0, "THE HISTORY WAS READ WITHOUT A MATCHING MERGE");
    assert_eq!(observations(&c), 2);
    let id = land(&c, 101);
    let history = History::read(&mut c).unwrap().unwrap();
    assert_eq!(history.by_merge.keys().copied().collect::<Vec<_>>(), [id]);
    assert_eq!(history.numbers, HashSet::from([101]));
    poll(&mut c, &config(), POLL2, &[]);
    stop_scan_hook();
    assert_seen(&c, 101, "a matching merge");
    assert_new(&c, 102, "no matching merge");
}

/// Known limit, the same as for an entry that TJ has read: a change that leaves the revision the
/// same, such as a label without a new `updated_at`, does not make the entry new again. This can
/// hide one of TJ's manual changes to one of our landed PRs.
#[test]
fn known_limit_marked_entries_become_new_exactly_when_read_entries_do() {
    const AUTO: i64 = 101;
    const READ: i64 = 102; // TJ opened the entry
    const THREAD: i64 = 103; // TJ marked the whole thread as seen
    const ALL: [i64; 3] = [AUTO, READ, THREAD];
    let later = "2026-12-01T03:20:00Z";
    let mut changes: Vec<(String, Vec<(&str, Value)>, bool)> = vec![
        ("title".into(), vec![("title", json!("Changed"))], true),
        ("body".into(), vec![("body", json!("Changed"))], true),
        ("reopened".into(), vec![("state", json!("open"))], true),
        ("review or any other new update time".into(), vec![("updated_at", json!(later))], true),
    ];
    for (key, value) in unset_fields() {
        changes.push((format!("{key}, same update time"), vec![(key, value.clone())], true));
        changes.push((
            format!("{key}, new update time"),
            vec![(key, value), ("updated_at", json!(later))],
            true,
        ));
    }
    for (case, change, shown) in changes {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &ALL.map(row));
        land(&c, AUTO);
        let sql = "SELECT id,revision FROM gh_intake WHERE remote_id=?1";
        let (id, revision): (i64, String) = c
            .query_row(sql, [format!("id:{}", READ * 10)], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        intake::mark_read(&mut c, id, &revision).unwrap();
        let through = intake::tile_counts(&c).unwrap().through;
        intake::mark_thread_seen(&mut c, "demo/project", THREAD, through).unwrap();
        poll(&mut c, &config(), POLL2, &[]);
        // Everything but the identity is the same, however the entry was marked.
        let saved = |c: &Connection, number: i64| -> (bool, String, String, String, String) {
            c.query_row(
                "SELECT read_revision=revision,title,body,state,updated_at FROM gh_intake WHERE number=?1",
                [number],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap()
        };
        for number in ALL {
            assert_seen(&c, number, &case);
            assert_eq!(saved(&c, number), saved(&c, AUTO), "{case}");
        }
        assert_eq!(observations(&c), 0, "{case}");
        let changed = ALL.map(|number| {
            let mut row = row(number);
            for (key, value) in &change {
                row[*key] = value.clone();
            }
            row
        });
        for t in ["2026-12-01T04:10:00Z", "2026-12-01T04:40:00Z"] {
            poll(&mut c, &config(), t, &changed);
            for number in ALL {
                if shown {
                    assert_new(&c, number, &case);
                } else {
                    assert_seen(&c, number, &case);
                }
            }
            let unread = if shown { ALL.len() } else { 0 };
            assert_eq!(intake::counts(&c).unwrap().unread, unread, "{case}");
            // Closed parent edits still reset the historical read mark, but
            // only open/reopened PR parents are actionable in the Now tile.
            let alert = if changed[0]["state"] == "closed" { 0 } else { unread };
            assert_eq!(intake::tile_counts(&c).unwrap().unread, alert, "{case}");
        }
        // A new comment is its own entry, and shows on all three threads.
        let report = poll_with(&mut c, &config(), at("2026-12-01T05:10:00Z"), |endpoint| {
            Ok(if endpoint.starts_with("repos/demo/project/issues/comments?") {
                ALL.map(|number| {
                    json!({"id": number, "user": {"id": 42, "login": "owner"}, "body": "Made up",
                        "html_url": format!("https://github.com/demo/project/pull/{number}#issuecomment-{number}"),
                        "issue_url": format!("https://api.github.com/repos/demo/project/issues/{number}"),
                        "created_at": later, "updated_at": later})
                })
                .to_vec()
            } else {
                vec![]
            })
        })
        .unwrap();
        assert!(report.failures.is_empty() && report.warnings.is_empty());
        for number in ALL {
            assert!(is_new(&c, number), "WRONGLY HIDDEN: a comment after {case}");
        }
        assert_eq!(intake::tile_counts(&c).unwrap().unread, ALL.len(), "{case}");
    }
}

/// Runs `work` once, on the given event row of the next scan.
fn on_scan_row(row: usize, mut work: impl FnMut() + 'static) -> std::rc::Rc<std::cell::Cell<usize>> {
    let count = std::rc::Rc::new(std::cell::Cell::new(0));
    let seen = count.clone();
    DURING_SCAN.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            seen.set(seen.get() + 1);
            if seen.get() == row {
                work();
            }
        }));
    });
    count
}
fn stop_scan_hook() {
    DURING_SCAN.with(|hook| *hook.borrow_mut() = None);
}

#[test]
fn the_write_lock_is_not_held_while_the_history_is_read() {
    let (dir, mut c) = db();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    const OTHERS: usize = 5000;
    let tx = c.transaction().unwrap();
    for n in 0..OTHERS {
        tx.execute(
            "INSERT INTO events(kind,actor,summary,details_json,created_at)
             VALUES('merge.status','agy','s',?1,'2026-11-01T00:00:00Z')",
            [json!({"merge_id": 100_000 + n, "status": "merged"}).to_string()],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    land(&c, 101);
    let other = Connection::open(dir.path().join("test.db")).unwrap();
    other.busy_timeout(std::time::Duration::ZERO).unwrap(); // a held lock fails at once
    let rows = on_scan_row(OTHERS / 2, move || {
        let wrote = other.execute(
            "INSERT INTO schema_meta(key,value) VALUES('made-up-heartbeat','1')",
            [],
        );
        assert!(wrote.is_ok(), "THE WRITE LOCK WAS HELD DURING THE SCAN");
    });
    poll(&mut c, &config(), POLL2, &[]);
    stop_scan_hook();
    assert_eq!(rows.get(), OTHERS + 2, "one scan of every merge event");
    assert_eq!(meta(&c, "made-up-heartbeat").unwrap().as_deref(), Some("1"));
    assert_seen(&c, 101, "a write by someone else during the scan");
}

#[test]
fn a_merge_event_that_changes_during_the_scan_waits_for_the_next_poll() {
    let added = "INSERT INTO events(kind,actor,summary,details_json,created_at)
         VALUES('merge.status','agy','s','{\"merge_id\":{m},\"status\":\"rejected\"}','2026-12-01T03:01:00Z')";
    let unrelated = added.replace("{m}", "999");
    for (case, sql, seen_later) in [
        ("an event was added for this merge", added.to_owned(), false),
        ("an event was added for another merge", unrelated, true),
        (
            // The first read saw `merged`. The row has no new event or time, so only the status
            // check under the lock can see this.
            "this merge's status changed without an event",
            "UPDATE merges SET status='rejected' WHERE id={m}".to_owned(),
            false,
        ),
        (
            "this merge's event changed",
            "UPDATE events SET details_json=json_set(details_json,'$.head_sha','x') WHERE kind='merge.status'".to_owned(),
            false,
        ),
    ] {
        let (dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        let id = land(&c, 101);
        let other = Connection::open(dir.path().join("test.db")).unwrap();
        let sql = sql.replace("{m}", &id.to_string());
        on_scan_row(1, move || {
            other.execute(&sql, []).unwrap();
        });
        poll(&mut c, &config(), POLL2, &[]);
        stop_scan_hook();
        assert_new(&c, 101, case);
        assert_eq!(observations(&c), 1, "{case}");
        poll(&mut c, &config(), "2026-12-01T04:10:00Z", &[]);
        if seen_later {
            assert_seen(&c, 101, case);
        } else {
            assert_new(&c, 101, case);
        }
    }
}

#[test]
fn entries_from_before_go_live_never_change() {
    let dir = tempdir().unwrap();
    let mut c = open_db(&dir.path().join("test.db")).unwrap();
    let mut open = row(102);
    open["state"] = json!("open");
    open["updated_at"] = json!(CREATED);
    poll(&mut c, &old_program(), POLL1, &[row(101), open]);
    let counts = |c: &Connection| intake::counts(c).unwrap().unread;
    assert_eq!(counts(&c), 2);
    land(&c, 101);
    land(&c, 102);
    for t in [POLL2, "2026-12-01T04:10:00Z"] {
        // 101 is unchanged. 102 is an old entry that changed after go-live.
        poll(&mut c, &config(), t, &[row(101), row(102)]);
        assert_new(&c, 101, "an unchanged old entry");
        assert_new(&c, 102, "a changed old entry");
        // The historical entries remain unread; Now excludes closed parents.
        assert_eq!((counts(&c), intake::tile_counts(&c).unwrap().unread), (2, 0));
    }
}

/// An entry first seen open, then closed after `between` ran.
fn closed_after(between: impl Fn(&mut Connection, &Value)) -> (TempDir, Connection) {
    let (dir, mut c) = db();
    let mut open = row(101);
    open["state"] = json!("open");
    open["updated_at"] = json!(CREATED);
    between(&mut c, &open);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[row(101)]);
    (dir, c)
}

#[test]
fn a_lost_damaged_or_bypassed_starting_id_hides_nothing() {
    let (_d, c) = closed_after(|c, open| poll(c, &config(), POLL1, &[open.clone()]));
    assert_seen(&c, 101, "nothing went wrong");
    let (_d, c) = closed_after(|c, open| poll(c, &old_program(), POLL1, &[open.clone()]));
    assert_new(&c, 101, "an older program added the entry");
    let (_d, c) = closed_after(|c, open| {
        poll(c, &config(), POLL1, &[open.clone()]);
        drop_meta(c, STATE_KEY).unwrap();
    });
    assert_new(&c, 101, "the starting ID was lost");
    for (case, text) in [
        ("not JSON", "nope".to_owned()),
        ("a wrong check", r#"{"v":1,"start_id":0,"activity_seq":1,"check":"0"}"#.to_owned()),
        ("an unknown version", {
            let mut s = State::new(0, 1);
            s.v = 2;
            serde_json::to_string(&s).unwrap()
        }),
    ] {
        let (_d, c) = closed_after(|c, open| {
            poll(c, &config(), POLL1, &[open.clone()]);
            assert_eq!(sequence(c, "gh_intake_activity").unwrap(), 1);
            put_meta(c, STATE_KEY, &text).unwrap();
        });
        assert_new(&c, 101, &format!("the starting ID was damaged: {case}"));
    }
}

#[test]
fn a_new_starting_id_is_never_lower() {
    let (_dir, mut c) = db();
    State::new(500, 99).save(&c).unwrap(); // valid, but the sequence does not match
    assert_eq!(starting_id(&c).unwrap(), 500);
    // Lost or damaged after entries were deleted: every ID ever used still counts.
    poll(&mut c, &old_program(), POLL1, &[row(101), row(102)]);
    c.execute("DELETE FROM gh_intake", []).unwrap();
    for text in ["", r#"{"v":1,"start_id":0,"activity_seq":2,"check":"0"}"#] {
        put_meta(&c, STATE_KEY, text).unwrap();
        assert_eq!(starting_id(&c).unwrap(), 2);
    }
    drop_meta(&c, STATE_KEY).unwrap();
    assert_eq!(starting_id(&c).unwrap(), 2);
}

#[test]
fn a_damaged_value_cannot_turn_the_check_off() {
    let (_dir, mut c) = db();
    put_meta(&c, STATE_KEY, r#"{"v":1,"start_id":9223372036854775807,"activity_seq":0,"check":"0"}"#)
        .unwrap();
    put_meta(&c, &format!("{OBS_PREFIX}{}", i64::MAX), "{}").unwrap();
    poll(&mut c, &config(), POLL1, &[row(101)]);
    land(&c, 101);
    poll(&mut c, &config(), POLL2, &[]);
    assert_seen(&c, 101, "after a damaged starting ID");
}

#[test]
fn an_older_landing_event_never_proves_a_newer_status_write() {
    for (case, first_event_at, second_saved_at, seen) in [
        ("first event, then the second write", LANDED, "2026-12-01T03:00:31Z", false),
        ("second write, then the first event", "2026-12-01T03:00:32Z", "2026-12-01T03:00:31Z", false),
        ("second write and first event in one second", LANDED, LANDED, false),
        // Known limit: whole seconds, so both writes save exactly the same time.
        ("limit_same_second_two_status_writes", LANDED, SAVED, true),
    ] {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        let id = land_as(&c, 101, HEAD, Some(&record(101)), SAVED, first_event_at);
        // The second write's own event is still missing (or was lost).
        let second = record(101);
        merge::set_merge_status_with_record(
            &c, id, "merged", "agy", None, Some(HEAD), Some(101), Some(&second),
        )
        .unwrap();
        c.execute("DELETE FROM events WHERE id=(SELECT MAX(id) FROM events)", []).unwrap();
        c.execute("UPDATE merges SET updated_at=?1 WHERE id=?2", params![second_saved_at, id]).unwrap();
        for t in [POLL2, "2026-12-01T04:10:00Z"] {
            poll(&mut c, &config(), t, &[]);
            if seen {
                assert_seen(&c, 101, case);
            } else {
                assert_new(&c, 101, case);
            }
        }
    }
}

#[test]
fn the_event_saves_the_exact_time_of_its_own_row_write() {
    let (_dir, c) = db();
    let m = merge::enqueue_merge(&c, None, "b", "dev", None, "claude", "s", None).unwrap();
    let rec = record(101);
    let saved = merge::set_merge_status_with_record(
        &c, m.id, "merged", "agy", None, Some(HEAD), Some(101), Some(&rec),
    )
    .unwrap();
    let at: String = c
        .query_row(
            "SELECT json_extract(details_json,'$.row_updated_at') FROM events ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(at, saved.updated_at);
}

#[test]
fn observations_are_limited_in_time_and_number() {
    for (case, next, seen) in [
        ("24 hours", "2026-12-02T03:10:00Z", true),
        ("24 hours and one second", "2026-12-02T03:10:01Z", false),
    ] {
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        land(&c, 101);
        poll(&mut c, &config(), next, &[row(101)]);
        if seen {
            assert_seen(&c, 101, case);
        } else {
            assert_new(&c, 101, case);
        }
        assert_eq!(observations(&c), 0, "{case}");
    }
    // Keys for entries that do not exist. A full list that has not expired leaves no room.
    for (case, saved_at, seen) in [
        ("a full list", POLL1, false),
        ("a full list that has expired", "2026-11-29T00:00:00Z", true),
    ] {
        let (_dir, mut c) = db();
        for n in 0..MAX_OBSERVATIONS {
            let saved = Observation {
                v: 1,
                revision: "x".into(),
                merged_at: CLOSED.into(),
                saved_at: saved_at.into(),
                observed_at: saved_at.into(),
            };
            let text = serde_json::to_string(&saved).unwrap();
            put_meta(&c, &format!("{OBS_PREFIX}{}", 1000 + n), &text).unwrap();
        }
        land(&c, 101);
        poll(&mut c, &config(), POLL1, &[row(101)]);
        if seen {
            assert_seen(&c, 101, case);
        } else {
            assert_new(&c, 101, case);
        }
        assert_eq!(observations(&c), 0);
    }
}

/// Visible metadata now covered by the exact receipt fingerprint.
fn unset_fields() -> Vec<(&'static str, Value)> {
    vec![
        ("labels", json!([{"name": "x"}])),
        ("assignees", json!([{"id": 42}])),
        ("milestone", json!({"id": 1, "number": 1})),
        ("locked", json!(true)),
        ("draft", json!(true)),
    ]
}

#[test]
fn a_shown_label_assignee_milestone_lock_or_draft_change_stays_new() {
    for (key, value) in unset_fields() {
        run(&format!("{key} changed"), false, |k| k.row[key] = value.clone());
        run(&format!("{key} missing"), false, |k| {
            k.row.as_object_mut().unwrap().remove(key);
        });
        // Same-second changes are visible before the mark, even if undone later.
        let (_dir, mut c) = db();
        poll(&mut c, &config(), POLL1, &[row(101)]);
        let mut changed = row(101);
        changed[key] = value;
        poll(&mut c, &config(), "2026-12-01T03:12:00Z", &[changed]);
        land(&c, 101);
        poll(&mut c, &config(), POLL2, &[row(101)]);
        assert_new(&c, 101, &format!("{key} changed, then undone, before the mark"));
    }
}

#[test]
fn a_branch_push_that_keeps_the_pr_from_merging_stays_new() {
    // GitHub merges the PR only if dev has the branch's head. Otherwise it stays open, or closes unmerged.
    run("pushed, still open", false, |k| {
        k.row["state"] = json!("open");
        k.row["closed_at"] = Value::Null;
        k.row["pull_request"]["merged_at"] = Value::Null;
    });
    run("pushed, closed unmerged", false, |k| k.row["pull_request"]["merged_at"] = Value::Null);
}

// Known limits. These record what the rule cannot see, not what it should do. GitHub returns the
// same row as for an untouched PR, so there is nothing in the feed to check.
fn limit_before_close(case: &str) {
    run(&format!("known limit before closing: {case}"), true, |_| {});
}
/// The change comes after the mark, with the same `updated_at` and revision.
fn limit_after_mark(case: &str, change: impl Fn(&mut Value)) {
    let (_dir, mut c) = db();
    land(&c, 101);
    poll(&mut c, &config(), POLL1, &[row(101)]);
    assert_seen(&c, 101, case);
    let mut later = row(101);
    change(&mut later);
    poll(&mut c, &config(), POLL2, &[later]);
    assert_seen(&c, 101, &format!("known limit: {case}"));
}
macro_rules! limit_tests {
    (before: $($before:ident),*; after: $($after:ident: $change:expr),*;) => {
        $(#[test] fn $before() { limit_before_close(stringify!($before)); })*
        $(#[test] fn $after() { limit_after_mark(stringify!($after), $change); })*
    };
}
limit_tests! {
    before:
        limit_before_close_review_without_inline_comment,
        limit_before_close_reviewer_request,
        limit_before_close_edit_then_undo,
        limit_before_close_label_then_undo,
        limit_before_close_assignee_then_undo,
        limit_before_close_milestone_then_undo,
        limit_before_close_lock_then_undo,
        limit_before_close_reopen_and_reclose,
        limit_before_close_branch_push_that_github_still_counts_as_merged;
    after:
        limit_same_second_review_without_inline_comment: |_: &mut Value| {},
        limit_same_second_reviewer_request: |_: &mut Value| {},
        limit_same_second_edit_then_undo: |_: &mut Value| {},
        limit_same_second_reopen_and_reclose: |_: &mut Value| {},
        // No feed change: branches moved after closing.
        limit_any_time_branch_push_after_closing: |_: &mut Value| {};

}

#[test]
fn same_second_visible_metadata_after_legacy_mark_becomes_new() {
    for (key, value) in unset_fields() {
        let (_dir, mut c) = db();
        land(&c, 101);
        poll(&mut c, &config(), POLL1, &[row(101)]);
        assert_seen(&c, 101, key);
        let mut changed = row(101);
        changed[key] = value;
        poll(&mut c, &config(), POLL2, &[changed]);
        assert_new(&c, 101, key);
    }
}

#[test]
fn record_file_is_strict_and_never_an_error() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("record.json");
    let good = serde_json::to_string(&record(101)).unwrap();
    let load = |files: &[OsString], status: &str, sha: Option<&str>, pr: Option<i64>| {
        load_landing_record(files, &config(), status, sha, pr)
    };
    let file = [path.clone().into_os_string()];
    let read = |text: &[u8]| {
        std::fs::write(&path, text).unwrap();
        load(&file, "merged", Some(HEAD), Some(101))
    };
    assert_eq!(read(good.as_bytes()), Ok(Some(record(101))));
    assert_eq!(
        good,
        format!(
            "{{\"v\":1,\"repo\":\"demo/project\",\"pr\":101,\"head_sha\":\"{HEAD}\",\"created_at\":\"{CREATED}\",\
             \"title_sha256\":\"9e16c7a3f7e01f34c151d25a81668569b7418d785118c2d174e1437a3421812d\",\
             \"body_sha256\":\"ac98c501f944c7948e6d3b004c195429c1c560027d9f96284ec2d6028d72381b\"}}"
        )
    );
    let bad: Vec<(&str, String)> = vec![
        ("empty", String::new()),
        ("not JSON", "{".into()),
        ("null", "null".into()),
        ("list form", format!("[1,\"demo/project\",101,\"{HEAD}\",\"{CREATED}\",\"{0}\",\"{0}\"]", "a".repeat(64))),
        ("trailing newline", format!("{good}\n")),
        ("leading space", format!(" {good}")),
        ("second value", format!("{good}{good}")),
        ("unknown field", good.replace("{\"v\":1,", "{\"v\":1,\"x\":1,")),
        ("repeated field", good.replace("{\"v\":1,", "{\"v\":1,\"v\":1,")),
        ("missing field", good.replace("\"pr\":101,", "")),
        ("wrong order", good.replace("{\"v\":1,\"repo\":\"demo/project\",", "{\"repo\":\"demo/project\",\"v\":1,")),
        ("escaped character", good.replace("demo/project", "demo\\/project")),
        ("version 2", good.replace("\"v\":1", "\"v\":2")),
        ("PR 0", good.replace("101", "0")),
        ("PR as text", good.replace("101", "\"101\"")),
        ("uppercase SHA", good.replace(HEAD, &HEAD.to_uppercase())),
        ("short SHA", good.replace(HEAD, &HEAD[1..])),
        ("invalid repo", good.replace("demo/project", "demo")),
        ("fractional time", good.replace(CREATED, "2026-12-01T03:00:00.000Z")),
        ("impossible date", good.replace(CREATED, "2026-13-01T03:00:00Z")),
        ("unpadded time", good.replace(CREATED, "2026-12-1T03:00:00Z")),
    ];
    for (case, text) in &bad {
        assert_eq!(read(text.as_bytes()), Err("the record is invalid"), "{case}");
    }
    assert_eq!(read(b"\xff\xfe"), Err("the record is invalid"));
    assert_eq!(read(&vec![b' '; MAX_RECORD_BYTES + 1]), Err("the file is too large"));

    std::fs::write(&path, &good).unwrap();
    let mismatch = Err("it does not match the configured repo, --pr and --sha");
    assert_eq!(load(&file, "merged", Some(OTHER_HEAD), Some(101)), mismatch);
    assert_eq!(load(&file, "merged", None, Some(101)), mismatch);
    assert_eq!(load(&file, "merged", Some(HEAD), Some(102)), mismatch);
    assert_eq!(load(&file, "merged", Some(HEAD), None), mismatch);
    let other = GithubConfig { repo: Some("demo/other".into()), ..config() };
    assert_eq!(load_landing_record(&file, &other, "merged", Some(HEAD), Some(101)), mismatch);
    assert_eq!(load(&file, "approved", Some(HEAD), Some(101)), Err("the status is not merged"));

    assert_eq!(load(&[], "merged", None, None), Ok(None));
    let one_file = Err("exactly one file is needed");
    assert_eq!(load(&[OsString::new()], "merged", Some(HEAD), Some(101)), one_file);
    assert_eq!(load(&[file[0].clone(), file[0].clone()], "merged", Some(HEAD), Some(101)), one_file);
    let at_path = |p: std::path::PathBuf| load(&[p.into_os_string()], "merged", Some(HEAD), Some(101));
    assert_eq!(at_path(dir.path().join("none")), Err("the file cannot be opened"));
    assert_eq!(at_path(dir.path().to_path_buf()), Err("it is not a regular file"));
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert_eq!(at_path(link), Err("the file cannot be opened"));
    let fifo = dir.path().join("fifo");
    let name = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    assert_eq!(at_path(fifo), Err("it is not a regular file")); // and it did not wait
}

#[test]
fn set_status_without_a_record_saves_the_same_event_as_before() {
    let (_dir, c) = db();
    let m = merge::enqueue_merge(&c, None, "b", "dev", None, "claude", "s", None).unwrap();
    merge::set_merge_status(&c, m.id, "merged", "agy", Some("n"), Some(HEAD), Some(5)).unwrap();
    let details: String = c
        .query_row("SELECT details_json FROM events ORDER BY id DESC LIMIT 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&details).unwrap(),
        json!({"merge_id": m.id, "item_id": null, "branch": "b", "status": "merged",
               "head_sha": HEAD, "closes_item": false})
    );
}
