//! One shared dashboard snapshot per change (#528).
//!
//! Every open tab and stream used to build its own 1.7 MB snapshot on every collector pass, and every rebuild had a
//! new hash, because liveness timestamps and budget counters move all the time. The hub keeps, per server and per
//! snapshot variant:
//! - the latest build, shared by `/api/snapshot`, `/api/stream` and every client, reused while nothing it depends on
//!   moved (see [`Freshness`]) and for at most [`MAX_REUSE`];
//! - a *published* hash per top-level key ("section"). Inside a section, significant fields change the hash on the
//!   next build. Coalesced fields (liveness timestamps, counters; see [`is_coalesced_leaf`]) are published at most once
//!   per [`COALESCE_EVERY`] for the whole variant, or together with a significant change of their section;
//! - the last [`HISTORY_LEN`] published hashes with their section hashes, so a client that holds one of them can be
//!   sent only the sections that changed since.
//!
//! The API contract is `peerswarm.state/work/data/2026/12/09/dashboard-traffic/API-CONTRACT.md` (sections 1-4).

use anyhow::Result;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::Value;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

/// Coalesced fields are published at most this often (agy's Q2 guard: liveness and budget counters only).
pub const COALESCE_EVERY: Duration = Duration::from_secs(30);
/// How many published hashes a variant remembers for `since=` reads and the tick's `changed` list.
pub const HISTORY_LEN: usize = 32;
/// A build is never reused for longer than this, even if nothing it watches moved.
pub const MAX_REUSE: Duration = Duration::from_secs(2);
/// Root keys that are never part of any hash.
const UNHASHED_ROOT_KEYS: [&str; 3] = ["server_time", "snapshot_hash", "snapshot_id"];

/// Which snapshot: the same query parameters must give the same hashes in `/api/snapshot` and `/api/stream`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Variant {
    pub slim: bool,
    pub series: bool,
    /// Bounded history (`bounded=1`); only meaningful with `slim`.
    pub bounded: bool,
}

impl Variant {
    fn tag(self) -> u8 {
        (self.slim as u8) | ((self.series as u8) << 1) | ((self.bounded as u8) << 2)
    }
}

/// What a build depends on besides the clock. A build is reused only while all three are unchanged.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Freshness {
    /// The server's version counter (bumped by every collector pass and by most saved edits).
    pub version: u64,
    /// Cheap database fingerprint of the tables whose changes must show at once (chat, mail, events, items, merges,
    /// reviews, asks), so CLI writes are seen without waiting for the collector.
    pub fingerprint: String,
    /// The number of the newest snapshot id handed to a saved edit. A build older than an edit is never reused.
    pub edit_seq: u64,
}

/// What the builder returns.
pub struct Fresh {
    pub value: Value,
    pub snapshot_id: String,
    pub server_time: String,
}

/// One shared build.
pub struct Built {
    /// The snapshot, with `snapshot_hash` set to the published hash.
    pub value: Value,
    pub hash: String,
    pub rev: u64,
    pub snapshot_id: String,
    pub server_time: String,
    /// Published hash of each section of this build.
    pub sections: Arc<BTreeMap<String, u64>>,
    freshness: Freshness,
    built_at: Instant,
    body: OnceLock<String>,
    gzip: OnceLock<Vec<u8>>,
}

impl Built {
    /// The JSON text, serialized once.
    pub fn body(&self) -> &str {
        self.body.get_or_init(|| serde_json::to_string(&self.value).unwrap_or_else(|_| "{}".to_string()))
    }

    /// The JSON text gzipped at level 6, compressed once for every client.
    pub fn gzip(&self) -> &[u8] {
        self.gzip.get_or_init(|| gzip6(self.body().as_bytes()))
    }
}

pub fn gzip6(raw: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::with_capacity(raw.len() / 4), Compression::new(6));
    if enc.write_all(raw).is_err() {
        return Vec::new();
    }
    enc.finish().unwrap_or_default()
}

struct SectionPub {
    sig: u64,
    coalesced_pub: u64,
}

#[derive(Default)]
struct SlotState {
    latest: Option<Arc<Built>>,
    sections: BTreeMap<String, SectionPub>,
    coalesced_pub_at: Option<Instant>,
    history: VecDeque<(String, Arc<BTreeMap<String, u64>>)>,
    rev: u64,
}

/// The hub of one running server (one `version` counter) on one database.
pub struct Hub {
    owner: Weak<AtomicU64>,
    db: PathBuf,
    slots: Mutex<HashMap<Variant, Arc<Mutex<SlotState>>>>,
}

/// The hub for this server. Servers are told apart by their `version` counter, so tests that run several servers in
/// one process never share builds. Hubs of stopped servers are dropped.
pub fn hub_for(db: &Path, version: &Arc<AtomicU64>) -> Arc<Hub> {
    static HUBS: Mutex<Vec<Arc<Hub>>> = Mutex::new(Vec::new());
    let mut hubs = HUBS.lock().unwrap_or_else(|e| e.into_inner());
    hubs.retain(|h| h.owner.strong_count() > 0);
    if let Some(h) = hubs
        .iter()
        .find(|h| h.db == db && h.owner.upgrade().is_some_and(|v| Arc::ptr_eq(&v, version)))
    {
        return Arc::clone(h);
    }
    let hub = Arc::new(Hub { owner: Arc::downgrade(version), db: db.to_path_buf(), slots: Mutex::new(HashMap::new()) });
    hubs.push(Arc::clone(&hub));
    hub
}

/// The sections that differ between two published section maps: (changed or added, removed).
fn diff_sections(old: &BTreeMap<String, u64>, new: &BTreeMap<String, u64>) -> (Vec<String>, Vec<String>) {
    let changed = new.iter().filter(|(k, h)| old.get(*k) != Some(*h)).map(|(k, _)| k.clone()).collect();
    let removed = old.keys().filter(|k| !new.contains_key(*k)).cloned().collect();
    (changed, removed)
}

impl Hub {
    pub fn new_detached() -> Self {
        Hub { owner: Weak::new(), db: PathBuf::new(), slots: Mutex::new(HashMap::new()) }
    }

    fn slot(&self, variant: Variant) -> Arc<Mutex<SlotState>> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(slots.entry(variant).or_default())
    }

    /// The latest build of `variant`: reused while `fresh` matches and it is younger than [`MAX_REUSE`], unless
    /// `force`; otherwise `build` runs (once, however many callers are waiting) and its result is published.
    pub fn get(&self, variant: Variant, fresh: Freshness, force: bool, build: impl FnOnce() -> Result<Fresh>) -> Result<Arc<Built>> {
        self.get_at(variant, fresh, force, Instant::now, build)
    }

    fn get_at(
        &self,
        variant: Variant,
        fresh: Freshness,
        force: bool,
        now: impl Fn() -> Instant,
        build: impl FnOnce() -> Result<Fresh>,
    ) -> Result<Arc<Built>> {
        let slot = self.slot(variant);
        let mut st = slot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(b) = st.latest.as_ref() {
            if !force && b.freshness == fresh && now().saturating_duration_since(b.built_at) < MAX_REUSE {
                return Ok(Arc::clone(b));
            }
        }
        let Fresh { mut value, snapshot_id, server_time } = build()?;
        let at = now();
        let sections = Arc::new(publish(&mut st, &value, at));
        let hash = combined_hash(variant, &sections);
        let changed = st.history.back().is_none_or(|(h, _)| *h != hash);
        if changed {
            st.rev += 1;
            st.history.push_back((hash.clone(), Arc::clone(&sections)));
            while st.history.len() > HISTORY_LEN {
                st.history.pop_front();
            }
        }
        if let Some(root) = value.as_object_mut() {
            root.insert("snapshot_hash".to_string(), Value::String(hash.clone()));
        }
        let built = Arc::new(Built {
            value,
            hash,
            rev: st.rev,
            snapshot_id,
            server_time,
            sections,
            freshness: fresh,
            built_at: at,
            body: OnceLock::new(),
            gzip: OnceLock::new(),
        });
        st.latest = Some(Arc::clone(&built));
        Ok(built)
    }

    /// What changed between the published hash `base` and `cur` (a build of `variant`): `None` when `base` is not
    /// among the last [`HISTORY_LEN`] published hashes.
    pub fn changes_since(&self, variant: Variant, base: &str, cur: &Built) -> Option<(Vec<String>, Vec<String>)> {
        let slot = self.slot(variant);
        let st = slot.lock().unwrap_or_else(|e| e.into_inner());
        let (_, old) = st.history.iter().rev().find(|(h, _)| h == base)?;
        Some(diff_sections(old, &cur.sections))
    }
}

/// Publish the sections of a new build and return their published hashes.
fn publish(st: &mut SlotState, value: &Value, now: Instant) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    let Some(root) = value.as_object() else {
        return out;
    };
    let due = st.coalesced_pub_at.is_none_or(|t| now.saturating_duration_since(t) >= COALESCE_EVERY);
    let mut published_coalesced = false;
    let mut seen = Vec::with_capacity(root.len());
    for (k, v) in root {
        if UNHASHED_ROOT_KEYS.contains(&k.as_str()) {
            continue;
        }
        let (sig, coalesced) = section_hashes(k, v);
        let coalesced_pub = match st.sections.get(k) {
            None => coalesced,
            Some(p) if p.sig != sig => coalesced, // a significant change carries the section's liveness with it
            Some(p) if p.coalesced_pub != coalesced && due => {
                published_coalesced = true;
                coalesced
            }
            Some(p) => p.coalesced_pub,
        };
        st.sections.insert(k.clone(), SectionPub { sig, coalesced_pub });
        let mut h = DefaultHasher::new();
        (sig, coalesced_pub).hash(&mut h);
        out.insert(k.clone(), h.finish());
        seen.push(k.as_str());
    }
    st.sections.retain(|k, _| seen.contains(&k.as_str()));
    if published_coalesced || st.coalesced_pub_at.is_none() {
        st.coalesced_pub_at = Some(now);
    }
    out
}

fn combined_hash(variant: Variant, sections: &BTreeMap<String, u64>) -> String {
    let mut h = DefaultHasher::new();
    variant.tag().hash(&mut h);
    for (k, v) in sections {
        k.len().hash(&mut h);
        k.hash(&mut h);
        v.hash(&mut h);
    }
    format!("{:016x}", h.finish())
}

/// Is this leaf a coalesced (liveness or counter) field? `section` is the top-level key, `key` the nearest object key
/// (array elements inherit their array's key), `path` the object keys from the section down to the leaf.
pub fn is_coalesced_leaf(section: &str, path: &[&str], key: &str, leaf: &Value) -> bool {
    match section {
        "host_telemetry" => true,
        "budget" => {
            (path.len() >= 2 && path[0] == "cluster" && path[1] == "gpus")
                || leaf.is_number()
                || key.ends_with("_at")
                || key == "routing_reason"
        }
        "jobs" => key == "last_checked_at",
        "subagents" => key == "last_seen_at" || key == "total_tokens",
        "peers" => key == "child_count" || key == "last_heartbeat_at",
        "summarizer" => leaf.is_number(),
        _ => false,
    }
}

/// (significant hash, coalesced hash) of one section.
pub fn section_hashes(section: &str, v: &Value) -> (u64, u64) {
    let mut sig = DefaultHasher::new();
    let mut co = DefaultHasher::new();
    section.hash(&mut sig);
    let mut path = Vec::new();
    walk(section, &mut path, section, v, &mut sig, &mut co);
    (sig.finish(), co.finish())
}

fn hash_leaf<H: Hasher>(v: &Value, h: &mut H) {
    match v {
        Value::Null => 0u8.hash(h),
        Value::Bool(b) => {
            1u8.hash(h);
            b.hash(h);
        }
        Value::Number(n) => {
            2u8.hash(h);
            n.to_string().hash(h);
        }
        Value::String(s) => {
            3u8.hash(h);
            s.len().hash(h);
            s.hash(h);
        }
        Value::Array(_) | Value::Object(_) => {}
    }
}

/// Buckets kept from the pre-#528 hash (`server::hash_snapshot_value`): clock-only progress inside these fields is not
/// a change. Returns the value to hash instead of the raw number.
fn bucketed(section: &str, key: &str, v: &Value) -> Option<(u8, i64)> {
    let secs = v.as_i64()?;
    match (section, key) {
        // The page alerts when oldest_unacked_age_secs > 900, shown in whole minutes.
        ("peers", "oldest_unacked_age_secs") => Some(if secs > 900 { (1, secs / 60) } else { (0, 0) }),
        ("ocr", "remaining_secs") => Some((2, secs / 15)),
        ("colab", "age_secs") => Some((3, secs / 60)),
        _ => None,
    }
}

fn walk<'a>(
    section: &str,
    path: &mut Vec<&'a str>,
    key: &str,
    v: &'a Value,
    sig: &mut DefaultHasher,
    co: &mut DefaultHasher,
) {
    // A whole subtree is coalesced when its container is (host telemetry, budget.cluster.gpus).
    let subtree_coalesced = section == "host_telemetry"
        || (section == "budget" && path.len() >= 2 && path[0] == "cluster" && path[1] == "gpus");
    match v {
        Value::Array(arr) => {
            let h = if subtree_coalesced { &mut *co } else { &mut *sig };
            4u8.hash(h);
            arr.len().hash(h);
            for item in arr {
                walk(section, path, key, item, sig, co);
            }
        }
        Value::Object(map) => {
            {
                let h = if subtree_coalesced { &mut *co } else { &mut *sig };
                5u8.hash(h);
            }
            for (k, val) in map {
                path.push(k.as_str());
                let child_coalesced = subtree_coalesced
                    || (section == "budget" && path.len() >= 2 && path[0] == "cluster" && path[1] == "gpus");
                let h = if child_coalesced { &mut *co } else { &mut *sig };
                k.len().hash(h);
                k.hash(h);
                if let Some(b) = bucketed(section, k, val) {
                    b.hash(&mut *sig);
                } else if val.is_array() || val.is_object() {
                    walk(section, path, k, val, sig, co);
                } else if is_coalesced_leaf(section, path, k, val) {
                    hash_leaf(val, co);
                } else {
                    hash_leaf(val, sig);
                }
                path.pop();
            }
            let h = if subtree_coalesced { &mut *co } else { &mut *sig };
            0xffu8.hash(h);
        }
        leaf => {
            if is_coalesced_leaf(section, path, key, leaf) {
                hash_leaf(leaf, co);
            } else {
                hash_leaf(leaf, sig);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::Cell;

    const V: Variant = Variant { slim: true, series: false, bounded: false };

    fn snap(job_checked: &str, item_status: &str, cpu: f64, tokens: i64, routing: &str) -> Value {
        json!({
            "server_time": job_checked,
            "snapshot_id": "aaaaaaaaaaaa:1",
            "items": [{ "id": 1, "status": item_status }],
            "jobs": [{ "id": 7, "status": "running", "last_checked_at": job_checked }],
            "host_telemetry": [{ "host": "raptor", "cpu_pct": cpu, "updated_ts_ms": 1 }],
            "budget": { "generated_at": job_checked, "peers": [{ "peer_id": "agy", "routing_status": routing,
                "tokens_1h": tokens, "routing_reason": format!("burn {tokens}"), "accounts": [{ "exhausted": false, "last_checked_at": job_checked }] }],
                "cluster": { "gpus": [{ "id": tokens, "util_pct": cpu }], "rebase_risk": "low" } },
            "operator_asks": [{ "id": 3, "status": "open" }],
        })
    }

    fn fresh(n: u64) -> Freshness {
        Freshness { version: n, fingerprint: String::new(), edit_seq: 0 }
    }

    /// Build `value` at `t` through the hub, as a new version.
    fn put(hub: &Hub, n: u64, t: Instant, value: Value) -> Arc<Built> {
        hub.get_at(V, fresh(n), false, || t, || Ok(Fresh { value, snapshot_id: format!("aaaaaaaaaaaa:{n}"), server_time: String::new() }))
            .unwrap()
    }

    #[test]
    fn liveness_and_counters_are_coalesced_but_status_changes_publish_at_once() {
        let hub = Hub::new_detached();
        let t0 = Instant::now();
        let a = put(&hub, 1, t0, snap("10:00:00", "open", 5.0, 100, "MODERATE"));
        assert_eq!(a.rev, 1);
        // Liveness timestamps, telemetry, budget counters and GPU samples moved 4 s later: same published hash.
        let b = put(&hub, 2, t0 + Duration::from_secs(4), snap("10:00:04", "open", 9.0, 180, "MODERATE"));
        assert_eq!(a.hash, b.hash);
        assert_eq!(b.rev, 1);
        assert_eq!(b.value["jobs"][0]["last_checked_at"], "10:00:04", "the body is always the newest build");
        // An item status change is immediate, and only `items` is listed as changed.
        let c = put(&hub, 3, t0 + Duration::from_secs(8), snap("10:00:08", "done", 9.5, 190, "MODERATE"));
        assert_ne!(b.hash, c.hash);
        assert_eq!(c.rev, 2);
        assert_eq!(hub.changes_since(V, &b.hash, &c), Some((vec!["items".to_string()], vec![])));
        // A budget state change is immediate too, and carries the budget's counters with it.
        let d = put(&hub, 4, t0 + Duration::from_secs(12), snap("10:00:12", "done", 9.5, 250, "CONSERVE"));
        assert_ne!(c.hash, d.hash);
        assert_eq!(hub.changes_since(V, &c.hash, &d), Some((vec!["budget".to_string()], vec![])));
        // Pure liveness keeps the hash until 30 s after the last coalesced publish, then publishes once.
        let e = put(&hub, 5, t0 + Duration::from_secs(20), snap("10:00:20", "done", 1.0, 250, "CONSERVE"));
        assert_eq!(d.hash, e.hash);
        let f = put(&hub, 6, t0 + Duration::from_secs(31), snap("10:00:31", "done", 2.0, 260, "CONSERVE"));
        assert_ne!(e.hash, f.hash);
        let (mut changed, removed) = hub.changes_since(V, &e.hash, &f).unwrap();
        changed.sort();
        assert_eq!(changed, vec!["budget", "host_telemetry", "jobs"]);
        assert!(removed.is_empty());
        let g = put(&hub, 7, t0 + Duration::from_secs(35), snap("10:00:35", "done", 3.0, 270, "CONSERVE"));
        assert_eq!(f.hash, g.hash, "the next liveness change waits for the next window");
        assert_eq!(g.value["snapshot_hash"], g.hash.as_str());
        assert!(hub.changes_since(V, "0000000000000000", &g).is_none(), "an unknown base has no diff");
    }

    #[test]
    fn operator_asks_and_chat_sections_are_never_coalesced() {
        let base = json!({ "operator_asks": [{ "id": 3, "status": "open", "updated_at": "a" }],
            "operator_chat": { "threads": { "claude": { "last_at": "x", "last_message_id": 1 } } } });
        for (path, val) in [("/operator_asks/0/status", json!("answered")), ("/operator_asks/0/updated_at", json!("b")),
            ("/operator_chat/threads/claude/last_at", json!("y")), ("/operator_chat/threads/claude/last_message_id", json!(2))] {
            let mut changed = base.clone();
            *changed.pointer_mut(path).unwrap() = val;
            let section = path.split('/').nth(1).unwrap();
            assert_ne!(section_hashes(section, &base[section]).0, section_hashes(section, &changed[section]).0, "{path}");
        }
    }

    #[test]
    fn old_buckets_still_apply() {
        let p = |secs: i64| section_hashes("peers", &json!([{ "id": "agy", "oldest_unacked_age_secs": secs }])).0;
        assert_eq!(p(120), p(900));
        assert_ne!(p(900), p(901));
        assert_ne!(p(901), p(965));
        let o = |secs: i64| section_hashes("ocr", &json!({ "providers": [{ "cooldown": { "remaining_secs": secs } }] })).0;
        assert_eq!(o(45), o(59));
        assert_ne!(o(44), o(45));
    }

    #[test]
    fn builds_are_shared_until_something_moves() {
        let hub = Hub::new_detached();
        let builds = Cell::new(0);
        let t0 = Instant::now();
        let get = |f: Freshness, force: bool, t: Instant| {
            hub.get_at(V, f, force, || t, || {
                builds.set(builds.get() + 1);
                Ok(Fresh { value: json!({ "items": [] }), snapshot_id: String::new(), server_time: String::new() })
            })
            .unwrap()
        };
        let a = get(fresh(1), false, t0);
        let b = get(fresh(1), false, t0 + Duration::from_millis(500));
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(builds.get(), 1);
        get(fresh(2), false, t0 + Duration::from_millis(600));
        assert_eq!(builds.get(), 2, "a version bump rebuilds");
        get(Freshness { fingerprint: "f".into(), ..fresh(2) }, false, t0 + Duration::from_millis(700));
        assert_eq!(builds.get(), 3, "a fingerprint change rebuilds");
        get(Freshness { fingerprint: "f".into(), edit_seq: 9, ..fresh(2) }, false, t0 + Duration::from_millis(800));
        assert_eq!(builds.get(), 4, "a saved edit rebuilds");
        get(Freshness { fingerprint: "f".into(), edit_seq: 9, ..fresh(2) }, true, t0 + Duration::from_millis(900));
        assert_eq!(builds.get(), 5, "force rebuilds");
        get(Freshness { fingerprint: "f".into(), edit_seq: 9, ..fresh(2) }, false, t0 + Duration::from_millis(900) + MAX_REUSE);
        assert_eq!(builds.get(), 6, "an old build is not reused");
    }

    #[test]
    fn variants_never_share_a_hash_and_hubs_follow_their_server() {
        let sections = BTreeMap::from([("items".to_string(), 1u64)]);
        assert_ne!(combined_hash(V, &sections), combined_hash(Variant { bounded: true, ..V }, &sections));
        let v1 = Arc::new(AtomicU64::new(1));
        let v2 = Arc::new(AtomicU64::new(1));
        let db = Path::new("/scratch/x.db");
        assert!(Arc::ptr_eq(&hub_for(db, &v1), &hub_for(db, &v1)));
        assert!(!Arc::ptr_eq(&hub_for(db, &v1), &hub_for(db, &v2)));
        assert!(!Arc::ptr_eq(&hub_for(db, &v1), &hub_for(Path::new("/scratch/y.db"), &v1)));
    }

    #[test]
    fn removed_sections_are_reported() {
        let hub = Hub::new_detached();
        let t0 = Instant::now();
        let a = put(&hub, 1, t0, json!({ "items": [], "github_intake": { "n": 1 } }));
        let b = put(&hub, 2, t0, json!({ "items": [] }));
        assert_eq!(hub.changes_since(V, &a.hash, &b), Some((vec![], vec!["github_intake".to_string()])));
        assert_eq!(hub.changes_since(V, &b.hash, &b), Some((vec![], vec![])));
    }
}
