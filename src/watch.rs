use crate::config::Workspace;
use crate::db::{get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::models::now_iso;
use crate::usage;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS wake_watches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_id TEXT NOT NULL,
    predicate TEXT NOT NULL,
    predicate_kind TEXT NOT NULL,
    target_resource TEXT,
    target_item_id INTEGER,
    target_job_id INTEGER,
    threshold INTEGER,
    target_status TEXT,
    target_label TEXT,
    intended_item_id INTEGER,
    reason TEXT NOT NULL,
    baseline_value TEXT,
    status TEXT NOT NULL DEFAULT 'armed',
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    fired_at TEXT,
    fire_detail TEXT,
    acted_at TEXT,
    acted_detail TEXT,
    resolved_at TEXT,
    resolve_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_wake_watches_peer_status
    ON wake_watches(peer_id, status, expires_at);
CREATE INDEX IF NOT EXISTS idx_wake_watches_status_expires
    ON wake_watches(status, expires_at);
CREATE INDEX IF NOT EXISTS idx_wake_watches_intended_item
    ON wake_watches(intended_item_id, status);
"#;

pub const DEFAULT_WATCH_TTL_MINS: i64 = 240; // 4h
pub const MIN_WATCH_TTL_MINS: i64 = 15;
pub const MAX_WATCH_TTL_MINS: i64 = 720; // 12h
const WATCH_ACTED_WINDOW_MINS: i64 = 15;
const COLLISION_HOLD_SECS: i64 = 300; // 5m grace for winner to claim slot/item

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeWatchRecord {
    pub id: i64,
    pub peer_id: String,
    pub predicate: String,
    pub predicate_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_resource: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_item_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_job_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub threshold: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intended_item_id: Option<i64>,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline_value: Option<String>,
    pub status: String,
    pub created_at: String,
    pub expires_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fired_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fire_detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acted_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acted_detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolve_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedPredicate {
    ResourceQueueLe {
        resource: String,
        threshold: i64,
    },
    ItemChange {
        item_id: i64,
        target_status: Option<String>,
    },
    MergeQueueLe {
        threshold: i64,
    },
    JobDone {
        job_id: i64,
    },
    NewReadyItem {
        label: Option<String>,
    },
    MilestoneChange,
}

impl ParsedPredicate {
    pub fn canonical(&self) -> String {
        match self {
            Self::ResourceQueueLe {
                resource,
                threshold,
            } => format!("resource_queue_le:{resource}:{threshold}"),
            Self::ItemChange {
                item_id,
                target_status: Some(st),
            } => format!("item_change:{item_id}:{st}"),
            Self::ItemChange {
                item_id,
                target_status: None,
            } => format!("item_change:{item_id}"),
            Self::MergeQueueLe { threshold } => format!("merge_queue_le:{threshold}"),
            Self::JobDone { job_id } => format!("job_done:{job_id}"),
            Self::NewReadyItem { label: Some(lbl) } => format!("new_ready_item:{lbl}"),
            Self::NewReadyItem { label: None } => "new_ready_item".to_string(),
            Self::MilestoneChange => "milestone_change".to_string(),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::ResourceQueueLe { .. } => "resource_queue_le",
            Self::ItemChange { .. } => "item_change",
            Self::MergeQueueLe { .. } => "merge_queue_le",
            Self::JobDone { .. } => "job_done",
            Self::NewReadyItem { .. } => "new_ready_item",
            Self::MilestoneChange => "milestone_change",
        }
    }
}

pub fn parse_ttl_mins(raw: Option<&str>) -> Result<i64> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_WATCH_TTL_MINS);
    };
    let lower = s.to_ascii_lowercase();
    let mins = if let Some(h) = lower.strip_suffix('h') {
        let v: f64 = h
            .trim()
            .parse()
            .with_context(|| format!("invalid --ttl '{s}' (expected e.g. 30m, 2h, 4h)"))?;
        (v * 60.0).round() as i64
    } else if let Some(m) = lower.strip_suffix('m') {
        m.trim()
            .parse::<i64>()
            .with_context(|| format!("invalid --ttl '{s}' (expected e.g. 30m, 2h, 4h)"))?
    } else {
        lower
            .parse::<i64>()
            .with_context(|| format!("invalid --ttl '{s}' (expected e.g. 30m, 2h, 4h)"))?
    };
    if mins <= 0 {
        bail!("--ttl must be positive (got '{s}')");
    }
    Ok(mins.clamp(MIN_WATCH_TTL_MINS, MAX_WATCH_TTL_MINS))
}

fn validate_item_status(raw: &str) -> Result<String> {
    let st = raw.trim().to_ascii_lowercase();
    match st.as_str() {
        "open" | "in_progress" | "review" | "blocked" | "done" | "cancelled" => Ok(st),
        _ => bail!(
            "unsupported item status '{raw}' in watch predicate (expected open|in_progress|review|blocked|done|cancelled)"
        ),
    }
}

/// Parse and validate a watch predicate string into its canonical typed form.
/// Accepted forms:
/// - `resource_queue_le:<res>:<N>` (aliases: `queue:<res>:<N>`, `resource:<res><=<N>`)
/// - `item_change:<id>[:<status>]` (aliases: `item:<id>[:<status>]`)
/// - `merge_queue_le:<N>` (aliases: `merges:<N>`, `merges<=<N>`)
/// - `job_done:<job_id>` (alias: `job:<job_id>`)
/// - `new_ready_item[:<label>]` (alias: `new_item[:<label>]`)
/// - `milestone_change` (alias: `milestone`)
pub fn parse_watch_predicate(
    raw: &str,
    ws: &Workspace,
    conn: &Connection,
) -> Result<ParsedPredicate> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--on predicate cannot be empty");
    }
    let lower = trimmed.to_ascii_lowercase();

    // 1. Shorthand `resource:<res><=<N>`
    if let Some(rest) = lower.strip_prefix("resource:") {
        if let Some((res, thr_s)) = rest.split_once("<=") {
            return validate_resource_predicate(res.trim(), thr_s.trim(), ws);
        }
    }
    if let Some(rest) = lower.strip_prefix("merges<=") {
        let thr: i64 = rest
            .trim()
            .parse()
            .with_context(|| format!("invalid threshold in '{raw}'"))?;
        if thr < 0 {
            bail!("merge queue threshold must be >= 0");
        }
        return Ok(ParsedPredicate::MergeQueueLe { threshold: thr });
    }

    let parts: Vec<&str> = lower.split(':').collect();
    match parts[0] {
        "resource_queue_le" | "queue" | "resource" => {
            if parts.len() != 3 {
                bail!(
                    "invalid resource predicate '{raw}': expected resource_queue_le:<resource>:<max_queued> (e.g. resource_queue_le:gpu0:1)"
                );
            }
            validate_resource_predicate(parts[1].trim(), parts[2].trim(), ws)
        }
        "item_change" | "item" => {
            if parts.len() < 2 || parts.len() > 3 {
                bail!(
                    "invalid item predicate '{raw}': expected item_change:<id> or item_change:<id>:<status>"
                );
            }
            let id_str = parts[1].trim().trim_start_matches('#');
            let item_id: i64 = id_str
                .parse()
                .with_context(|| format!("invalid item ID '{id_str}' in '{raw}'"))?;
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM items WHERE id = ?1)",
                params![item_id],
                |r| r.get(0),
            )?;
            if !exists {
                bail!("item #{item_id} does not exist");
            }
            let target_status = if parts.len() == 3 && !parts[2].trim().is_empty() && parts[2].trim() != "any" {
                Some(validate_item_status(parts[2])?)
            } else {
                None
            };
            Ok(ParsedPredicate::ItemChange {
                item_id,
                target_status,
            })
        }
        "merge_queue_le" | "merges" => {
            if parts.len() != 2 {
                bail!("invalid merge predicate '{raw}': expected merge_queue_le:<N> (e.g. merge_queue_le:3)");
            }
            let thr: i64 = parts[1]
                .trim()
                .parse()
                .with_context(|| format!("invalid threshold in '{raw}'"))?;
            if thr < 0 {
                bail!("merge queue threshold must be >= 0");
            }
            Ok(ParsedPredicate::MergeQueueLe { threshold: thr })
        }
        "job_done" | "job" => {
            if parts.len() != 2 {
                bail!("invalid job predicate '{raw}': expected job_done:<job_id>");
            }
            let id_str = parts[1].trim().trim_start_matches('#');
            let job_id: i64 = id_str
                .parse()
                .with_context(|| format!("invalid job ID '{id_str}' in '{raw}'"))?;
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id = ?1)",
                params![job_id],
                |r| r.get(0),
            )?;
            if !exists {
                bail!("job #{job_id} does not exist");
            }
            Ok(ParsedPredicate::JobDone { job_id })
        }
        "new_ready_item" | "new_item" => {
            if parts.len() > 2 {
                bail!("invalid new_ready_item predicate '{raw}': expected new_ready_item or new_ready_item:<label>");
            }
            let label = parts
                .get(1)
                .map(|s| s.trim().trim_start_matches("label=").to_string())
                .filter(|s| !s.is_empty());
            Ok(ParsedPredicate::NewReadyItem { label })
        }
        "milestone_change" | "milestone" => {
            if parts.len() != 1 {
                bail!("invalid milestone predicate '{raw}': expected milestone_change");
            }
            Ok(ParsedPredicate::MilestoneChange)
        }
        _ => bail!(
            "unknown watch predicate '{raw}'. Supported: resource_queue_le:<res>:<N> | item_change:<id>[:<status>] | merge_queue_le:<N> | job_done:<id> | new_ready_item[:<label>] | milestone_change"
        ),
    }
}

fn validate_resource_predicate(res: &str, thr_s: &str, ws: &Workspace) -> Result<ParsedPredicate> {
    if res.is_empty() {
        bail!("resource name cannot be empty");
    }
    let known = res == "any"
        || ws.config.resources.definitions.contains_key(res)
        || ws.config.resources.order.iter().any(|r| r == res)
        || ws.allocatable_pool(res).is_some();
    if !known {
        let mut valid: Vec<&str> = ws
            .config
            .resources
            .definitions
            .keys()
            .map(String::as_str)
            .chain(ws.allocatable_pools().map(|(k, _)| k.as_str()))
            .collect();
        valid.sort();
        valid.dedup();
        bail!(
            "unknown resource '{res}'. Valid resources: {} (or 'any')",
            if valid.is_empty() {
                "(none configured)".to_string()
            } else {
                valid.join(", ")
            }
        );
    }
    let threshold: i64 = thr_s
        .parse()
        .with_context(|| format!("invalid queue threshold '{thr_s}'"))?;
    if threshold < 0 {
        bail!("resource queue threshold must be >= 0");
    }
    Ok(ParsedPredicate::ResourceQueueLe {
        resource: res.to_string(),
        threshold,
    })
}

fn ticket_matches_watch_resource(
    ws: Option<&Workspace>,
    list: &[String],
    resource: &str,
) -> bool {
    if resource == "any" {
        return true;
    }
    if let Some(w) = ws {
        if let Some(pool) = w.allocatable_pool(resource) {
            return list.iter().any(|tok| {
                tok == resource
                    || crate::config::parse_pool_count_token(tok)
                        .is_some_and(|(p, _)| p == resource)
                    || pool.members.iter().any(|m| m == tok)
            });
        }
        if let Some((pool_name, _)) = w.pool_for_member(resource) {
            return list.iter().any(|tok| {
                tok == resource
                    || crate::config::parse_pool_count_token(tok)
                        .is_some_and(|(p, _)| p == pool_name)
            });
        }
    }
    list.iter().any(|tok| {
        tok == resource
            || crate::config::parse_pool_count_token(tok).is_some_and(|(p, _)| p == resource)
    })
}

fn count_queued_tickets_for_resource(
    ws: Option<&Workspace>,
    conn: &Connection,
    resource: &str,
) -> i64 {
    let Ok(mut stmt) = conn.prepare("SELECT resources_json FROM resource_tickets WHERE state = 'queued'") else {
        return 0;
    };
    let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) else {
        return 0;
    };
    let mut count = 0i64;
    for raw in rows.flatten() {
        if resource == "any" {
            count += 1;
            continue;
        }
        if let Ok(list) = serde_json::from_str::<Vec<String>>(&raw) {
            if ticket_matches_watch_resource(ws, &list, resource) {
                count += 1;
            }
        }
    }
    count
}

fn count_pending_merges(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM merges WHERE status IN ('pending', 'testing', 'approved')",
        [],
        |r| r.get(0),
    )
    .unwrap_or(0)
}

fn item_change_snapshot(conn: &Connection, item_id: i64) -> Option<(String, String, i64)> {
    let (status, updated_at): (String, String) = conn
        .query_row(
            "SELECT status, updated_at FROM items WHERE id = ?1",
            params![item_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .ok()??;
    let max_cmt_id: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(id), 0) FROM item_comments WHERE item_id = ?1",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    Some((status, updated_at, max_cmt_id))
}

fn ready_open_item_ids(conn: &Connection, label_filter: Option<&str>) -> Vec<i64> {
    let Ok(mut stmt) = conn.prepare(
        "SELECT i.id, COALESCE(i.labels, '')
         FROM items i
         WHERE i.status = 'open'
           AND NOT EXISTS (
               SELECT 1 FROM item_deps d
               JOIN items b ON b.id = d.blocker_id
               WHERE d.blocked_id = i.id AND b.status NOT IN ('done', 'cancelled')
           )
         ORDER BY i.id ASC",
    ) else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))) else {
        return Vec::new();
    };
    let needle = label_filter.map(|s| s.to_ascii_lowercase());
    let mut out = Vec::new();
    for (id, labels) in rows.flatten() {
        if let Some(ref want) = needle {
            let has_lbl = labels
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .any(|l| l == *want);
            if !has_lbl {
                continue;
            }
        }
        out.push(id);
    }
    out
}

fn active_milestone_snapshot(conn: &Connection) -> String {
    conn.query_row(
        "SELECT id, title, status, updated_at FROM milestones WHERE is_active = 1 ORDER BY id DESC LIMIT 1",
        [],
        |r| {
            Ok(format!(
                "{}|{}|{}|{}",
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?
            ))
        },
    )
    .optional()
    .ok()
    .flatten()
    .unwrap_or_else(|| "none".to_string())
}

fn capture_baseline(conn: &Connection, pred: &ParsedPredicate) -> Option<String> {
    match pred {
        ParsedPredicate::ItemChange {
            item_id,
            target_status: None,
        } => item_change_snapshot(conn, *item_id)
            .map(|(st, upd, cmt)| format!("{st}|{upd}|{cmt}")),
        ParsedPredicate::NewReadyItem { label } => {
            let ids = ready_open_item_ids(conn, label.as_deref());
            let joined: Vec<String> = ids.into_iter().map(|i| i.to_string()).collect();
            Some(joined.join(","))
        }
        ParsedPredicate::MilestoneChange => Some(active_milestone_snapshot(conn)),
        _ => None,
    }
}

fn row_to_watch(r: &rusqlite::Row<'_>) -> rusqlite::Result<WakeWatchRecord> {
    Ok(WakeWatchRecord {
        id: r.get(0)?,
        peer_id: r.get(1)?,
        predicate: r.get(2)?,
        predicate_kind: r.get(3)?,
        target_resource: r.get(4)?,
        target_item_id: r.get(5)?,
        target_job_id: r.get(6)?,
        threshold: r.get(7)?,
        target_status: r.get(8)?,
        target_label: r.get(9)?,
        intended_item_id: r.get(10)?,
        reason: r.get(11)?,
        baseline_value: r.get(12)?,
        status: r.get(13)?,
        created_at: r.get(14)?,
        expires_at: r.get(15)?,
        fired_at: r.get(16)?,
        fire_detail: r.get(17)?,
        acted_at: r.get(18)?,
        acted_detail: r.get(19)?,
        resolved_at: r.get(20)?,
        resolve_reason: r.get(21)?,
    })
}

const SELECT_WATCH_COLS: &str = "SELECT id, peer_id, predicate, predicate_kind, target_resource, target_item_id,
    target_job_id, threshold, target_status, target_label, intended_item_id, reason, baseline_value,
    status, created_at, expires_at, fired_at, fire_detail, acted_at, acted_detail, resolved_at, resolve_reason
    FROM wake_watches";

pub fn get_watch(conn: &Connection, id: i64) -> Result<WakeWatchRecord> {
    conn.query_row(
        &format!("{SELECT_WATCH_COLS} WHERE id = ?1"),
        params![id],
        row_to_watch,
    )
    .with_context(|| format!("watch #{id} not found"))
}

pub struct AddWatchInput<'a> {
    pub peer_id: &'a str,
    pub on_predicate: &'a str,
    pub intended_item_id: Option<i64>,
    pub reason: &'a str,
    pub ttl: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AddWatchResult {
    pub watch: WakeWatchRecord,
    pub deduplicated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub already_satisfied_note: Option<String>,
}

pub fn add_watch_at(
    ws: &Workspace,
    conn: &Connection,
    input: AddWatchInput<'_>,
    now: DateTime<Utc>,
) -> Result<AddWatchResult> {
    let peer_id = input.peer_id.trim();
    if peer_id.is_empty() {
        bail!("--peer is required (or set PEERSWARM_PEER)");
    }
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{peer_id}'");
    }
    let reason = input.reason.trim();
    if reason.is_empty() {
        bail!("--reason is required so PeerSwarm can track why work was deferred");
    }
    if let Some(iid) = input.intended_item_id {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM items WHERE id = ?1)",
            params![iid],
            |r| r.get(0),
        )?;
        if !exists {
            bail!("intended --item #{iid} does not exist");
        }
    }

    let parsed = parse_watch_predicate(input.on_predicate, ws, conn)?;
    let ttl_mins = parse_ttl_mins(input.ttl)?;
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let expires_s = (now + ChronoDuration::minutes(ttl_mins))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let canonical = parsed.canonical();
    let kind = parsed.kind();
    let baseline = capture_baseline(conn, &parsed);

    let (target_resource, target_item_id, target_job_id, threshold, target_status, target_label) =
        match &parsed {
            ParsedPredicate::ResourceQueueLe {
                resource,
                threshold,
            } => (Some(resource.as_str()), None, None, Some(*threshold), None, None),
            ParsedPredicate::ItemChange {
                item_id,
                target_status,
            } => (
                None,
                Some(*item_id),
                None,
                None,
                target_status.as_deref(),
                None,
            ),
            ParsedPredicate::MergeQueueLe { threshold } => {
                (None, None, None, Some(*threshold), None, None)
            }
            ParsedPredicate::JobDone { job_id } => (None, None, Some(*job_id), None, None, None),
            ParsedPredicate::NewReadyItem { label } => {
                (None, None, None, None, None, label.as_deref())
            }
            ParsedPredicate::MilestoneChange => (None, None, None, None, None, None),
        };

    // Deduplicate against any existing armed watch for same (peer, canonical predicate, intended_item_id)
    let existing_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM wake_watches
             WHERE peer_id = ?1
               AND status = 'armed'
               AND predicate = ?2
               AND COALESCE(intended_item_id, -1) = COALESCE(?3, -1)
             ORDER BY id DESC LIMIT 1",
            params![peer_id, canonical, input.intended_item_id],
            |r| r.get(0),
        )
        .optional()?;

    let (watch_id, deduplicated) = if let Some(eid) = existing_id {
        conn.execute(
            "UPDATE wake_watches
             SET reason = ?1, expires_at = ?2, baseline_value = COALESCE(?3, baseline_value)
             WHERE id = ?4",
            params![reason, expires_s, baseline, eid],
        )?;
        (eid, true)
    } else {
        conn.execute(
            "INSERT INTO wake_watches
                (peer_id, predicate, predicate_kind, target_resource, target_item_id, target_job_id,
                 threshold, target_status, target_label, intended_item_id, reason, baseline_value,
                 status, created_at, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'armed', ?13, ?14)",
            params![
                peer_id,
                canonical,
                kind,
                target_resource,
                target_item_id,
                target_job_id,
                threshold,
                target_status,
                target_label,
                input.intended_item_id,
                reason,
                baseline,
                now_s,
                expires_s
            ],
        )?;
        let id = conn.last_insert_rowid();
        let _ = log_event(
            conn,
            "watch.add",
            peer_id,
            &format!(
                "Armed wake watch #{id} ({canonical}{}): {reason}",
                input
                    .intended_item_id
                    .map(|i| format!(" for #{i}"))
                    .unwrap_or_default()
            ),
            Some(&serde_json::json!({
                "watch_id": id,
                "peer_id": peer_id,
                "predicate": canonical,
                "intended_item_id": input.intended_item_id,
                "ttl_mins": ttl_mins,
            })),
        );
        (id, false)
    };

    let watch = get_watch(conn, watch_id)?;
    let already_satisfied_note = evaluate_predicate_satisfied_with_ws(Some(ws), conn, &watch)
        .map(|detail| format!("Predicate is already satisfied ({detail}) and will fire on the next housekeeping tick."));

    Ok(AddWatchResult {
        watch,
        deduplicated,
        already_satisfied_note,
    })
}

pub fn add_watch(ws: &Workspace, conn: &Connection, input: AddWatchInput<'_>) -> Result<AddWatchResult> {
    add_watch_at(ws, conn, input, Utc::now())
}

pub fn list_watches(
    conn: &Connection,
    peer_filter: Option<&str>,
    status_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<WakeWatchRecord>> {
    let st = status_filter.unwrap_or("armed").trim().to_ascii_lowercase();
    let lim = limit.clamp(1, 500) as i64;
    let mut sql = format!("{SELECT_WATCH_COLS} WHERE 1=1");
    let mut binds: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(p) = peer_filter.map(str::trim).filter(|s| !s.is_empty()) {
        binds.push(rusqlite::types::Value::Text(p.to_string()));
        sql.push_str(&format!(" AND peer_id = ?{}", binds.len()));
    }
    if st != "all" {
        binds.push(rusqlite::types::Value::Text(st));
        sql.push_str(&format!(" AND status = ?{}", binds.len()));
    }
    binds.push(rusqlite::types::Value::Integer(lim));
    sql.push_str(&format!(" ORDER BY id DESC LIMIT ?{}", binds.len()));

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(binds), row_to_watch)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub fn cancel_watch(
    conn: &Connection,
    watch_id: i64,
    peer_filter: Option<&str>,
) -> Result<WakeWatchRecord> {
    let rec = get_watch(conn, watch_id)?;
    if let Some(p) = peer_filter.map(str::trim).filter(|s| !s.is_empty()) {
        if rec.peer_id != p {
            bail!(
                "watch #{watch_id} belongs to '{}', not '{}' (omit --peer or pass matching peer)",
                rec.peer_id,
                p
            );
        }
    }
    if rec.status != "armed" {
        bail!("watch #{watch_id} is already '{}' (cannot cancel)", rec.status);
    }
    let now_s = now_iso();
    conn.execute(
        "UPDATE wake_watches SET status = 'cancelled', resolved_at = ?1, resolve_reason = 'cancelled by peer'
         WHERE id = ?2 AND status = 'armed'",
        params![now_s, watch_id],
    )?;
    let _ = log_event(
        conn,
        "watch.cancel",
        &rec.peer_id,
        &format!("Cancelled wake watch #{watch_id} ({})", rec.predicate),
        Some(&serde_json::json!({ "watch_id": watch_id, "peer_id": rec.peer_id })),
    );
    get_watch(conn, watch_id)
}

pub fn clear_watches(
    conn: &Connection,
    peer_id: &str,
    item_id: Option<i64>,
) -> Result<usize> {
    let peer = peer_id.trim();
    if peer.is_empty() {
        bail!("--peer is required (or set PEERSWARM_PEER)");
    }
    let now_s = now_iso();
    let reason = match item_id {
        Some(iid) => format!("cleared by {peer} for item #{iid}"),
        None => format!("cleared by {peer}"),
    };
    let changed = match item_id {
        Some(iid) => conn.execute(
            "UPDATE wake_watches
             SET status = 'cancelled', resolved_at = ?1, resolve_reason = ?2
             WHERE peer_id = ?3 AND status = 'armed' AND intended_item_id = ?4",
            params![now_s, reason, peer, iid],
        )?,
        None => conn.execute(
            "UPDATE wake_watches
             SET status = 'cancelled', resolved_at = ?1, resolve_reason = ?2
             WHERE peer_id = ?3 AND status = 'armed'",
            params![now_s, reason, peer],
        )?,
    };
    if changed > 0 {
        let _ = log_event(
            conn,
            "watch.clear",
            peer,
            &format!("Cleared {changed} armed wake watch(es) for {peer}"),
            Some(&serde_json::json!({
                "peer_id": peer,
                "item_id": item_id,
                "cleared": changed,
            })),
        );
    }
    Ok(changed)
}

/// Automatically resolve obsolete armed watches and credit `acted_at` on recently-fired watches
/// when a peer starts a durable job or claims/updates/closes an item.
pub fn auto_resolve_watches_for_item_action(
    conn: &Connection,
    actor_peer: Option<&str>,
    item_id: i64,
    action_label: &str,
    is_terminal_close: bool,
) {
    let now = Utc::now();
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let act_cutoff = (now - ChronoDuration::minutes(WATCH_ACTED_WINDOW_MINS))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    if is_terminal_close {
        let _ = conn.execute(
            "UPDATE wake_watches
             SET status = 'resolved', resolved_at = ?1, resolve_reason = ?2
             WHERE status = 'armed' AND intended_item_id = ?3",
            params![
                now_s,
                format!("intended item #{item_id} closed ({action_label})"),
                item_id
            ],
        );
    } else if let Some(actor) = actor_peer.map(str::trim).filter(|s| !s.is_empty()) {
        // Starting work supersedes scheduling triggers for all peers. Job completion
        // watches still need their specific result, even when another peer starts work.
        let _ = conn.execute(
            "UPDATE wake_watches
             SET status = 'resolved', resolved_at = ?1, resolve_reason = ?2
             WHERE status = 'armed' AND peer_id = ?3 AND intended_item_id = ?4
               AND predicate_kind != 'job_done'",
            params![
                now_s,
                format!("{actor} started work on #{item_id} ({action_label})"),
                actor,
                item_id
            ],
        );
        let _ = conn.execute(
            "UPDATE wake_watches
             SET status = 'resolved', resolved_at = ?1, resolve_reason = ?2
             WHERE status = 'armed' AND peer_id != ?3 AND intended_item_id = ?4
               AND predicate_kind != 'job_done'",
            params![
                now_s,
                format!("intended item #{item_id} claimed/started by {actor}"),
                actor,
                item_id
            ],
        );
        // Credit `acted_at` on any recently-fired watch for `actor`
        let _ = conn.execute(
            "UPDATE wake_watches
             SET acted_at = ?1, acted_detail = ?2
             WHERE status = 'fired'
               AND peer_id = ?3
               AND acted_at IS NULL
               AND fired_at >= ?4",
            params![
                now_s,
                format!("{action_label} on #{item_id}"),
                actor,
                act_cutoff
            ],
        );
    }
}

/// Evaluate whether a single armed watch's predicate is satisfied right now.
/// Returns `Some(human_detail)` if satisfied, else `None`.
pub fn evaluate_predicate_satisfied(conn: &Connection, w: &WakeWatchRecord) -> Option<String> {
    evaluate_predicate_satisfied_with_ws(None, conn, w)
}

pub fn evaluate_predicate_satisfied_with_ws(
    ws: Option<&Workspace>,
    conn: &Connection,
    w: &WakeWatchRecord,
) -> Option<String> {
    match w.predicate_kind.as_str() {
        "resource_queue_le" => {
            let res = w.target_resource.as_deref()?;
            let thr = w.threshold?;
            let q = count_queued_tickets_for_resource(ws, conn, res);
            if q <= thr {
                Some(format!("resource `{res}` queue is now {q} (<= {thr})"))
            } else {
                None
            }
        }
        "item_change" => {
            let iid = w.target_item_id?;
            let (cur_status, cur_upd, cur_cmt) = item_change_snapshot(conn, iid)?;
            if let Some(ref want) = w.target_status {
                let matched = cur_status == *want
                    || (want == "done" && cur_status == "cancelled");
                if matched {
                    Some(format!("item #{iid} reached status `{cur_status}`"))
                } else {
                    None
                }
            } else {
                let cur_fp = format!("{cur_status}|{cur_upd}|{cur_cmt}");
                if w.baseline_value.as_deref() != Some(cur_fp.as_str()) {
                    Some(format!(
                        "item #{iid} updated (status=`{cur_status}`, comments={cur_cmt})"
                    ))
                } else {
                    None
                }
            }
        }
        "merge_queue_le" => {
            let thr = w.threshold?;
            let pending = count_pending_merges(conn);
            if pending <= thr {
                Some(format!("pending merge queue is now {pending} (<= {thr})"))
            } else {
                None
            }
        }
        "job_done" => {
            let jid = w.target_job_id?;
            let row: Option<(String, String, Option<i32>)> = conn
                .query_row(
                    "SELECT name, status, exit_code FROM jobs WHERE id = ?1",
                    params![jid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .ok()?;
            let (name, st, exit) = row?;
            if !matches!(st.as_str(), "queued" | "running" | "dispatching" | "staging") {
                let exit_s = exit.map(|c| format!(" exit={c}")).unwrap_or_default();
                Some(format!("job #{jid} '{name}' finished ({st}{exit_s})"))
            } else {
                None
            }
        }
        "new_ready_item" => {
            let base: HashSet<i64> = w
                .baseline_value
                .as_deref()
                .unwrap_or("")
                .split(',')
                .filter_map(|s| s.trim().parse::<i64>().ok())
                .collect();
            let cur = ready_open_item_ids(conn, w.target_label.as_deref());
            let newly_ready: Vec<i64> = cur.into_iter().filter(|id| !base.contains(id)).collect();
            if !newly_ready.is_empty() {
                let ids_s: Vec<String> = newly_ready.iter().take(4).map(|id| format!("#{id}")).collect();
                let lbl_s = w
                    .target_label
                    .as_deref()
                    .map(|l| format!(" (label={l})"))
                    .unwrap_or_default();
                Some(format!(
                    "{} newly ready open item(s){lbl_s}: {}",
                    newly_ready.len(),
                    ids_s.join(", ")
                ))
            } else {
                None
            }
        }
        "milestone_change" => {
            let cur = active_milestone_snapshot(conn);
            if w.baseline_value.as_deref() != Some(cur.as_str()) {
                Some(format!("active milestone changed ({cur})"))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn collision_key_for_watch(w: &WakeWatchRecord) -> String {
    if let Some(iid) = w.intended_item_id {
        format!("item:{iid}")
    } else if w.predicate_kind == "resource_queue_le" {
        format!(
            "resource:{}",
            w.target_resource.as_deref().unwrap_or("any")
        )
    } else if w.predicate_kind == "merge_queue_le" {
        "merges".to_string()
    } else {
        format!("peer:{}:{}", w.peer_id, w.id)
    }
}

fn collision_hold_meta_key(col_key: &str) -> String {
    format!("watch.collision_hold.{col_key}")
}

fn collision_hold_blocks_peer(
    conn: &Connection,
    col_key: &str,
    peer_id: &str,
    now: DateTime<Utc>,
) -> bool {
    if col_key.starts_with("peer:") {
        return false;
    }
    let Some(val) = get_meta(conn, &collision_hold_meta_key(col_key)) else {
        return false;
    };
    let Some((winner, ts_s)) = val.split_once('|') else {
        return false;
    };
    if winner == peer_id {
        return false;
    }
    let Ok(ts) = DateTime::parse_from_rfc3339(ts_s) else {
        return false;
    };
    (now - ts.with_timezone(&Utc)).num_seconds() < COLLISION_HOLD_SECS
}

fn has_unread_wake_mail(conn: &Connection, peer_id: &str) -> bool {
    conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM messages
             WHERE to_peer = ?1
               AND acked_at IS NULL
               AND subject LIKE 'Wake trigger fired:%'
         )",
        params![peer_id],
        |r| r.get::<_, bool>(0),
    )
    .unwrap_or(false)
}

#[derive(Debug, Clone, Serialize)]
pub struct WatchFiredBatch {
    pub peer_id: String,
    pub mail_id: i64,
    pub watch_ids: Vec<i64>,
    pub subject: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WatchHeldEntry {
    pub watch_id: i64,
    pub peer_id: String,
    pub predicate: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct WatchEvalSummary {
    pub expired: usize,
    pub auto_resolved: usize,
    pub acted_credited: usize,
    pub held_by_collision: usize,
    pub held_reasons: BTreeMap<String, usize>,
    pub held_watches: Vec<WatchHeldEntry>,
    pub fired_batches: Vec<WatchFiredBatch>,
}

impl WatchEvalSummary {
    fn record_hold(&mut self, w: &WakeWatchRecord, reason: &str) {
        *self.held_reasons.entry(reason.to_string()).or_insert(0) += 1;
        if reason == "collision" {
            self.held_by_collision += 1;
        }
        self.held_watches.push(WatchHeldEntry {
            watch_id: w.id,
            peer_id: w.peer_id.clone(),
            predicate: w.predicate.clone(),
            reason: reason.to_string(),
        });
    }
}

pub fn format_watch_eval_text(rep: &WatchEvalSummary) -> String {
    let mut out = String::new();
    let held_total: usize = rep.held_reasons.values().sum();
    let held_part = if rep.held_reasons.is_empty() {
        "held=0".to_string()
    } else {
        let breakdown: Vec<String> = rep
            .held_reasons
            .iter()
            .map(|(reason, count)| format!("{reason}={count}"))
            .collect();
        format!("held={held_total} ({})", breakdown.join(", "))
    };
    out.push_str(&format!(
        "Watch eval: fired={} batch(es) | expired={} | auto_resolved={} | acted={} | {}\n",
        rep.fired_batches.len(),
        rep.expired,
        rep.auto_resolved,
        rep.acted_credited,
        held_part
    ));
    for b in &rep.fired_batches {
        out.push_str(&format!(
            "  -> {} (mail #{}, watches {:?}): {}\n",
            b.peer_id, b.mail_id, b.watch_ids, b.subject
        ));
    }
    for h in &rep.held_watches {
        out.push_str(&format!(
            "  held: watch #{} ({}, {}): {}\n",
            h.watch_id, h.peer_id, h.predicate, h.reason
        ));
    }
    out
}

/// Evaluate all armed wake watches against live SQLite state:
/// 1. Expire overdue watches (`expires_at <= now`)
/// 2. Credit `acted_at` on recently-fired watches when the peer started a job/subagent/item update
/// 3. Auto-resolve obsolete watches (intended item closed, claimed by another peer, or already live)
/// 4. Arbitrate cross-peer collisions (wake highest-priority peer first; hold runner-ups 5m)
/// 5. Batch per-peer triggered watches into one concise wake mail (`allow_nudge: true`).
pub fn evaluate_watches_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<WatchEvalSummary> {
    let mut summary = WatchEvalSummary::default();
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    // 1. Expire overdue armed watches
    summary.expired = conn.execute(
        "UPDATE wake_watches
         SET status = 'expired', resolved_at = ?1, resolve_reason = 'TTL expired'
         WHERE status = 'armed' AND expires_at <= ?1",
        params![now_s],
    )?;

    // 2. Reconcile `acted_at` for recently-fired watches
    {
        let act_cutoff = (now - ChronoDuration::minutes(WATCH_ACTED_WINDOW_MINS))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut stmt = conn.prepare(
            "SELECT id, peer_id, fired_at FROM wake_watches
             WHERE status = 'fired' AND acted_at IS NULL AND fired_at >= ?1",
        )?;
        let pending_act: Vec<(i64, String, String)> = stmt
            .query_map(params![act_cutoff], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        for (wid, peer_id, fired_at) in pending_act {
            let job_hit: Option<(i64, String)> = conn
                .query_row(
                    "SELECT id, name FROM jobs WHERE peer_id = ?1 AND started_at > ?2 ORDER BY id ASC LIMIT 1",
                    params![peer_id, fired_at],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .ok()
                .flatten();
            let sa_hit: Option<String> = if job_hit.is_none() {
                conn.query_row(
                    "SELECT COALESCE(name, 'worker') FROM subagents WHERE peer_id = ?1 AND started_at > ?2 ORDER BY started_at ASC LIMIT 1",
                    params![peer_id, fired_at],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten()
            } else {
                None
            };
            let item_hit: Option<String> = if job_hit.is_none() && sa_hit.is_none() {
                conn.query_row(
                    "SELECT summary FROM events WHERE actor = ?1 AND kind = 'item.update' AND created_at > ?2 ORDER BY id ASC LIMIT 1",
                    params![peer_id, fired_at],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten()
            } else {
                None
            };

            let detail = if let Some((jid, jname)) = job_hit {
                Some(format!("started job #{jid} '{jname}'"))
            } else if let Some(sname) = sa_hit {
                Some(format!("spawned subagent '{sname}'"))
            } else {
                item_hit
            };

            if let Some(d) = detail {
                let n = conn.execute(
                    "UPDATE wake_watches SET acted_at = ?1, acted_detail = ?2 WHERE id = ?3 AND acted_at IS NULL",
                    params![now_s, d, wid],
                )?;
                summary.acted_credited += n;
            }
        }
    }

    // Load remaining armed watches
    let armed = list_watches(conn, None, Some("armed"), 500)?;
    if armed.is_empty() {
        return Ok(summary);
    }

    // 3. Auto-resolve watches whose intended item is now closed, claimed by another peer, or had
    //    NEW live work started strictly after the watch was created.
    //    - As in the launch/claim hook, job_done survives ownership changes and new work.
    //    - Never auto-resolve a peer's own watch because of a pre-existing subagent/job that was
    //      already running before `w.created_at`.
    let live_sa_items_after = |since_ts: &str, peer: &str, item_id: i64| -> bool {
        let Ok(mut stmt) = conn.prepare(
            "SELECT COALESCE(name, ''), COALESCE(brief, ''), COALESCE(worktree_path, '')
             FROM subagents
             WHERE status = 'running' AND peer_id = ?1 AND started_at > ?2",
        ) else {
            return false;
        };
        let Ok(rows) = stmt.query_map(params![peer, since_ts], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        }) else {
            return false;
        };
        for (name, brief, wt) in rows.flatten() {
            if crate::schedule::extract_hash_item_ids(&name).contains(&item_id)
                || crate::schedule::extract_hash_item_ids(&brief).contains(&item_id)
                || crate::schedule::extract_slug_item_candidates(&name)
                    .iter()
                    .any(|(_, cid)| *cid == item_id)
            {
                return true;
            }
            if let Some(slug) = wt.trim().trim_end_matches('/').rsplit('/').next() {
                if let Some(tail) = slug.rsplit(['-', '_']).next() {
                    if tail.parse::<i64>().ok() == Some(item_id) {
                        return true;
                    }
                }
            }
        }
        false
    };

    let mut active_armed = Vec::with_capacity(armed.len());
    for w in armed {
        if let Some(iid) = w.intended_item_id {
            let item_row: Option<(String, Option<String>)> = conn
                .query_row(
                    "SELECT status, owner_peer FROM items WHERE id = ?1",
                    params![iid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .ok()
                .flatten();
            let resolve_why = match item_row {
                None => Some(format!("intended item #{iid} no longer exists")),
                Some((ref st, _)) if matches!(st.as_str(), "done" | "cancelled") => {
                    Some(format!("intended item #{iid} is already `{st}`"))
                }
                _ if w.predicate_kind == "job_done" => None,
                Some((ref st, Some(ref owner))) if st == "in_progress" && owner != &w.peer_id => {
                    Some(format!("intended item #{iid} is now in_progress by `{owner}`"))
                }
                _ => {
                    // Only resolve for live jobs/subagents started STRICTLY AFTER `w.created_at`
                    // (or live jobs owned by another peer on the same intended item).
                    let has_new_or_foreign_job: bool = conn
                        .query_row(
                            "SELECT EXISTS(
                                 SELECT 1 FROM jobs
                                 WHERE item_id = ?1
                                   AND status IN ('queued', 'running')
                                   AND (started_at > ?2 OR COALESCE(peer_id, '') != ?3)
                             )",
                            params![iid, w.created_at, w.peer_id],
                            |r| r.get(0),
                        )
                        .unwrap_or(false);
                    if has_new_or_foreign_job || live_sa_items_after(&w.created_at, &w.peer_id, iid)
                    {
                        Some(format!("new live execution started on intended item #{iid}"))
                    } else {
                        None
                    }
                }
            };
            if let Some(why) = resolve_why {
                conn.execute(
                    "UPDATE wake_watches SET status = 'resolved', resolved_at = ?1, resolve_reason = ?2
                     WHERE id = ?3 AND status = 'armed'",
                    params![now_s, why, w.id],
                )?;
                summary.auto_resolved += 1;
                continue;
            }
        }
        active_armed.push(w);
    }

    if active_armed.is_empty() {
        return Ok(summary);
    }

    // Load live peer eligibility state, running subagent counts, and scheduler priority scores
    struct PeerWatchState {
        desired_state: String,
        schedule_state: String,
        breaker_state: String,
        has_unread_wake_mail: bool,
        running_sa: i64,
        max_wip: i64,
    }
    let mut peer_states: HashMap<String, PeerWatchState> = HashMap::new();
    let default_max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1) as i64;

    if let Ok(mut stmt) = conn.prepare(
        "SELECT id, desired_state, schedule_state, breaker_state FROM peers",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        }) {
            for (pid, desired_state, schedule_state, breaker_state) in rows.flatten() {
                let unread_wake = has_unread_wake_mail(conn, &pid);
                let running_sa: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
                        params![pid],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                peer_states.insert(
                    pid,
                    PeerWatchState {
                        desired_state,
                        schedule_state,
                        breaker_state,
                        has_unread_wake_mail: unread_wake,
                        running_sa,
                        max_wip: default_max_wip,
                    },
                );
            }
        }
    }

    // Live budget routing weights for collision tie-breaking
    let budget_weights: HashMap<String, (f64, f64)> = usage::compute_budget_report(ws, conn)
        .map(|rep| {
            rep.peers
                .into_iter()
                .map(|p| {
                    let excess = p
                        .pacing
                        .as_ref()
                        .and_then(|pc| pc.projected_excess_above_reserve_pct)
                        .unwrap_or(0.0);
                    (p.peer_id, (p.routing_weight, excess))
                })
                .collect()
        })
        .unwrap_or_default();

    // 4. Evaluate predicates first, then apply peer/WIP/collision gates with explicit hold reasons
    struct TriggeredCandidate {
        watch: WakeWatchRecord,
        detail: String,
        col_key: String,
    }
    let mut triggered: Vec<TriggeredCandidate> = Vec::new();
    for w in active_armed {
        let Some(detail) = evaluate_predicate_satisfied_with_ws(Some(ws), conn, &w) else {
            continue;
        };
        let Some(peer) = peer_states.get(&w.peer_id) else {
            summary.record_hold(&w, "peer_unknown");
            continue;
        };
        if peer.desired_state != "running" {
            summary.record_hold(&w, "peer_not_running");
            continue;
        }
        if peer.schedule_state != "active" {
            summary.record_hold(&w, "schedule_inactive");
            continue;
        }
        if peer.breaker_state == "open" {
            summary.record_hold(&w, "breaker_open");
            continue;
        }
        if peer.has_unread_wake_mail {
            summary.record_hold(&w, "unread_wake_mail");
            continue;
        }
        if peer.running_sa >= peer.max_wip {
            summary.record_hold(&w, "wip_cap");
            continue;
        }
        let col_key = collision_key_for_watch(&w);
        if collision_hold_blocks_peer(conn, &col_key, &w.peer_id, now) {
            summary.record_hold(&w, "collision");
            continue;
        }
        triggered.push(TriggeredCandidate {
            watch: w,
            detail,
            col_key,
        });
    }

    if triggered.is_empty() {
        return Ok(summary);
    }

    // 5. Cross-peer collision arbitration: per collision key, pick highest-priority peer;
    //    hold other peers' competing watches armed for 5 minutes so there is no thundering herd.
    let mut by_col: BTreeMap<String, Vec<TriggeredCandidate>> = BTreeMap::new();
    for c in triggered {
        by_col.entry(c.col_key.clone()).or_default().push(c);
    }

    let mut per_peer_winners: BTreeMap<String, Vec<(WakeWatchRecord, String)>> = BTreeMap::new();
    for (col_key, mut group) in by_col {
        let distinct_peers: HashSet<&str> = group.iter().map(|c| c.watch.peer_id.as_str()).collect();
        if distinct_peers.len() <= 1 {
            for c in group {
                per_peer_winners
                    .entry(c.watch.peer_id.clone())
                    .or_default()
                    .push((c.watch, c.detail));
            }
            continue;
        }

        // Rank competing peers: higher budget weight -> higher projected excess -> fewer running subagents -> FIFO watch id
        group.sort_by(|a, b| {
            let (aw, aex) = budget_weights.get(&a.watch.peer_id).copied().unwrap_or((1.0, 0.0));
            let (bw, bex) = budget_weights.get(&b.watch.peer_id).copied().unwrap_or((1.0, 0.0));
            let asa = peer_states.get(&a.watch.peer_id).map(|p| p.running_sa).unwrap_or(0);
            let bsa = peer_states.get(&b.watch.peer_id).map(|p| p.running_sa).unwrap_or(0);
            bw.partial_cmp(&aw)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| bex.partial_cmp(&aex).unwrap_or(std::cmp::Ordering::Equal))
                .then_with(|| asa.cmp(&bsa))
                .then_with(|| a.watch.id.cmp(&b.watch.id))
        });

        let winner_peer = group[0].watch.peer_id.clone();
        let _ = set_meta(
            conn,
            &collision_hold_meta_key(&col_key),
            &format!("{winner_peer}|{now_s}"),
        );
        for c in group {
            if c.watch.peer_id == winner_peer {
                per_peer_winners
                    .entry(c.watch.peer_id.clone())
                    .or_default()
                    .push((c.watch, c.detail));
            } else {
                summary.record_hold(&c.watch, "collision");
            }
        }
    }

    // 6. Dispatch one batched wake mail per peer and mark watches `fired`
    for (peer_id, items) in per_peer_winners {
        if items.is_empty() {
            continue;
        }
        let watch_ids: Vec<i64> = items.iter().map(|(w, _)| w.id).collect();
        let subject = if items.len() == 1 {
            let (w, detail) = &items[0];
            let item_tag = w
                .intended_item_id
                .map(|id| format!(" (#{id})"))
                .unwrap_or_default();
            format!("Wake trigger fired: {detail}{item_tag}")
        } else {
            format!(
                "Wake trigger fired: {} registered trigger(s) ready for {peer_id}",
                items.len()
            )
        };

        let mut body = String::new();
        body.push_str(&format!(
            "Your registered wake trigger(s) fired on `{peer_id}` — act now to claim/launch the unblocked work (or cancel/re-register if plans changed):\n\n"
        ));
        for (w, detail) in &items {
            let item_tag = w
                .intended_item_id
                .map(|id| format!(" -> intended item **#{id}**"))
                .unwrap_or_default();
            body.push_str(&format!(
                "- **Watch #{}** (`{}`){item_tag}: **{}**\n  - Your reason: {}\n",
                w.id, w.predicate, detail, w.reason
            ));
        }

        // Mark fired BEFORE rendering remaining active watches so the footer lists only still-armed watches
        for (w, detail) in &items {
            conn.execute(
                "UPDATE wake_watches
                 SET status = 'fired', fired_at = ?1, fire_detail = ?2
                 WHERE id = ?3 AND status = 'armed'",
                params![now_s, detail, w.id],
            )?;
        }

        let remaining = render_active_watches_section(conn, &peer_id, now);
        if !remaining.is_empty() {
            body.push('\n');
            body.push_str(&remaining);
        } else {
            body.push_str("\n(No other armed watches remain. Register a new one anytime with `peerswarm watch add --peer ");
            body.push_str(&peer_id);
            body.push_str(" --on <predicate> [--item <id>] --reason \"...\"`.)\n");
        }

        let sent = mail::send_mail(
            ws,
            conn,
            SendMailInput {
                from_peer: crate::mail::SYSTEM_SENDER,
                to_target: &peer_id,
                kind: "request",
                priority: "normal",
                subject: &subject,
                body: &body,
                item_id: items.first().and_then(|(w, _)| w.intended_item_id),
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        )?;
        let mail_id = sent.messages.first().map(|m| m.id).unwrap_or(0);
        let _ = log_event(
            conn,
            "watch.fire",
            "operator",
            &format!("{subject} -> {peer_id} (mail #{mail_id})"),
            Some(&serde_json::json!({
                "peer_id": peer_id,
                "mail_id": mail_id,
                "watch_ids": watch_ids,
            })),
        );
        summary.fired_batches.push(WatchFiredBatch {
            peer_id,
            mail_id,
            watch_ids,
            subject,
        });
    }

    Ok(summary)
}

pub fn evaluate_watches(ws: &Workspace, conn: &Connection) -> Result<WatchEvalSummary> {
    evaluate_watches_at(ws, conn, Utc::now())
}

/// Return the number of currently armed, non-expired wake watches registered by `peer_id`.
pub fn armed_watch_count_for_peer(conn: &Connection, peer_id: &str, now: DateTime<Utc>) -> usize {
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    conn.query_row(
        "SELECT COUNT(*) FROM wake_watches
         WHERE peer_id = ?1 AND status = 'armed' AND expires_at > ?2",
        params![peer_id, now_s],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
    .max(0) as usize
}

/// Return the set of item IDs that `peer_id` currently has an `armed`, non-expired wake watch on
/// (via `intended_item_id` or `target_item_id`), so scheduling shortlists skip items the peer
/// explicitly parked on a watch and surface fresh, immediately implementable tickets instead.
pub fn armed_watched_item_ids_for_peer_at(
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> HashSet<i64> {
    let mut set = HashSet::new();
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let Ok(mut stmt) = conn.prepare(
        "SELECT intended_item_id, target_item_id
         FROM wake_watches
         WHERE peer_id = ?1 AND status = 'armed' AND expires_at > ?2",
    ) else {
        return set;
    };
    let Ok(rows) = stmt.query_map(params![peer_id, now_s], |r| {
        Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?))
    }) else {
        return set;
    };
    for (intended, target) in rows.flatten() {
        if let Some(id) = intended {
            set.insert(id);
        }
        if let Some(id) = target {
            set.insert(id);
        }
    }
    set
}

pub fn armed_watched_item_ids_for_peer(conn: &Connection, peer_id: &str) -> HashSet<i64> {
    armed_watched_item_ids_for_peer_at(conn, peer_id, Utc::now())
}

/// Render a compact markdown block listing a peer's currently armed wake watches
/// (included in every scheduling/GPU-idle poke and `peerswarm activate`).
pub fn render_active_watches_section(
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> String {
    let Ok(watches) = list_watches(conn, Some(peer_id), Some("armed"), 20) else {
        return String::new();
    };
    if watches.is_empty() {
        return String::new();
    }
    let mut out = format!("### Your Active Wake Watches ({})\n", watches.len());
    for w in &watches {
        let ttl_left = DateTime::parse_from_rfc3339(&w.expires_at)
            .ok()
            .map(|dt| {
                let mins = (dt.with_timezone(&Utc) - now).num_minutes().max(0);
                if mins >= 60 {
                    format!("{:.1}h left", mins as f64 / 60.0)
                } else {
                    format!("{mins}m left")
                }
            })
            .unwrap_or_else(|| "?".to_string());
        let item_s = w
            .intended_item_id
            .map(|i| format!(" | item=#{i}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "- **#{}** `{}`{item_s} ({ttl_left}) — {}\n",
            w.id, w.predicate, w.reason
        ));
    }
    out.push_str(&format!(
        "_Clear stale watches with `peerswarm watch cancel <id>` or `peerswarm watch clear --peer {peer_id}`._\n"
    ));
    out
}

#[derive(Debug, Clone, Serialize)]
pub struct WatchStallBucket {
    pub bucket: String,
    pub count: usize,
    pub fired: usize,
    pub acted: usize,
    pub expired: usize,
    pub avg_wait_mins: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct WatchStatsReport {
    pub window_hours: u64,
    pub total: usize,
    pub armed: usize,
    pub fired: usize,
    pub acted: usize,
    pub expired: usize,
    pub cancelled: usize,
    pub resolved: usize,
    pub action_rate_pct: Option<f64>,
    pub top_blockers: Vec<WatchStallBucket>,
}

pub fn watch_stats_at(
    conn: &Connection,
    now: DateTime<Utc>,
    window_hours: u64,
) -> Result<WatchStatsReport> {
    let hours = window_hours.clamp(1, 24 * 30);
    let since_s = (now - ChronoDuration::hours(hours as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(&format!(
        "{SELECT_WATCH_COLS} WHERE created_at >= ?1 ORDER BY id DESC"
    ))?;
    let rows: Vec<WakeWatchRecord> = stmt
        .query_map(params![since_s], row_to_watch)?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut armed = 0usize;
    let mut fired = 0usize;
    let mut acted = 0usize;
    let mut expired = 0usize;
    let mut cancelled = 0usize;
    let mut resolved = 0usize;

    struct Acc {
        count: usize,
        fired: usize,
        acted: usize,
        expired: usize,
        wait_mins_sum: f64,
        wait_samples: usize,
    }
    let mut buckets: BTreeMap<String, Acc> = BTreeMap::new();

    for w in &rows {
        match w.status.as_str() {
            "armed" => armed += 1,
            "fired" => fired += 1,
            "expired" => expired += 1,
            "cancelled" => cancelled += 1,
            "resolved" => resolved += 1,
            _ => {}
        }
        if w.acted_at.is_some() {
            acted += 1;
        }
        let key = match w.predicate_kind.as_str() {
            "resource_queue_le" => format!(
                "resource:{}",
                w.target_resource.as_deref().unwrap_or("any")
            ),
            "item_change" => format!(
                "item:#{}",
                w.target_item_id.unwrap_or(0)
            ),
            "job_done" => "job_done".to_string(),
            "merge_queue_le" => "merge_queue".to_string(),
            "new_ready_item" => match w.target_label.as_deref() {
                Some(l) => format!("new_ready_item:{l}"),
                None => "new_ready_item".to_string(),
            },
            other => other.to_string(),
        };
        let acc = buckets.entry(key).or_insert(Acc {
            count: 0,
            fired: 0,
            acted: 0,
            expired: 0,
            wait_mins_sum: 0.0,
            wait_samples: 0,
        });
        acc.count += 1;
        if w.status == "fired" {
            acc.fired += 1;
        }
        if w.acted_at.is_some() {
            acc.acted += 1;
        }
        if w.status == "expired" {
            acc.expired += 1;
        }
        if let Ok(c_dt) = DateTime::parse_from_rfc3339(&w.created_at) {
            let end_dt = w
                .fired_at
                .as_deref()
                .or(w.resolved_at.as_deref())
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or(now);
            let mins = (end_dt - c_dt.with_timezone(&Utc)).num_seconds().max(0) as f64 / 60.0;
            acc.wait_mins_sum += mins;
            acc.wait_samples += 1;
        }
    }

    let mut top_blockers: Vec<WatchStallBucket> = buckets
        .into_iter()
        .map(|(bucket, a)| WatchStallBucket {
            bucket,
            count: a.count,
            fired: a.fired,
            acted: a.acted,
            expired: a.expired,
            avg_wait_mins: if a.wait_samples > 0 {
                ((a.wait_mins_sum / a.wait_samples as f64) * 10.0).round() / 10.0
            } else {
                0.0
            },
        })
        .collect();
    top_blockers.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.bucket.cmp(&b.bucket)));

    let action_rate_pct = if fired > 0 {
        Some(((acted as f64 / fired as f64) * 1000.0).round() / 10.0)
    } else {
        None
    };

    Ok(WatchStatsReport {
        window_hours: hours,
        total: rows.len(),
        armed,
        fired,
        acted,
        expired,
        cancelled,
        resolved,
        action_rate_pct,
        top_blockers,
    })
}

pub fn format_watch_stats_text(rep: &WatchStatsReport) -> String {
    let mut out = format!("=== PeerSwarm Wake Watch Stats (last {}h) ===\n", rep.window_hours);
    let conv = rep
        .action_rate_pct
        .map(|p| format!("{p:.1}%"))
        .unwrap_or_else(|| "-".to_string());
    out.push_str(&format!(
        "Total: {} | armed={} | fired={} (acted={}, conv={}) | expired={} | cancelled={} | resolved={}\n",
        rep.total, rep.armed, rep.fired, rep.acted, conv, rep.expired, rep.cancelled, rep.resolved
    ));
    if rep.top_blockers.is_empty() {
        out.push_str("(No wake watches recorded in this window.)\n");
    } else {
        out.push_str("\nTop Stall Triggers:\n");
        for b in rep.top_blockers.iter().take(12) {
            out.push_str(&format!(
                "  {:<24} count={:<3} fired={:<3} acted={:<3} expired={:<3} avg_wait={:.1}m\n",
                b.bucket, b.count, b.fired, b.acted, b.expired, b.avg_wait_mins
            ));
        }
    }
    out
}

pub fn format_watch_list_text(watches: &[WakeWatchRecord], now: DateTime<Utc>) -> String {
    if watches.is_empty() {
        return "No matching wake watches.\n".to_string();
    }
    let mut out = String::new();
    for w in watches {
        let item_s = w
            .intended_item_id
            .map(|i| format!(" item=#{i}"))
            .unwrap_or_default();
        let timing = if w.status == "armed" {
            DateTime::parse_from_rfc3339(&w.expires_at)
                .ok()
                .map(|dt| {
                    let mins = (dt.with_timezone(&Utc) - now).num_minutes().max(0);
                    format!("ttl={}m", mins)
                })
                .unwrap_or_else(|| "ttl=?".to_string())
        } else if let Some(ref f) = w.fired_at {
            let act = if w.acted_at.is_some() { " acted" } else { "" };
            format!("fired={f}{act}")
        } else if let Some(ref r) = w.resolve_reason {
            format!("note={r}")
        } else {
            w.status.clone()
        };
        out.push_str(&format!(
            "#{} [{}|{}] {}{} ({}) — {}\n",
            w.id, w.status, w.peer_id, w.predicate, item_s, timing, w.reason
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn test_ws_and_db() -> (tempfile::TempDir, Workspace, Connection) {
        let dir = tempdir().unwrap();
        let cfg = r#"
[project]
name = "testproj"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"

[resources]
order = ["gpu0", "gpu1", "sparks"]

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.sparks]
capacity = 1
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), cfg).unwrap();
        let ws = Workspace::discover(Some(dir.path())).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        (dir, ws, conn)
    }

    #[test]
    fn watch_add_dedupe_cancel_clear_and_validation() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES (100, 'GPU bench', 'task', 'open', 'p1', 'standard', 'gpu', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        // Unknown resource must fail fast
        assert!(add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource_queue_le:bogus_gpu:1",
                intended_item_id: Some(100),
                reason: "waiting",
                ttl: Some("2h"),
            },
            now
        )
        .is_err());

        // Empty reason must fail
        assert!(add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource_queue_le:gpu0:1",
                intended_item_id: Some(100),
                reason: "   ",
                ttl: None,
            },
            now
        )
        .is_err());

        // Add + dedupe on identical (peer, predicate, intended_item)
        let r1 = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource:gpu0<=1",
                intended_item_id: Some(100),
                reason: "gpu0 queue saturated",
                ttl: Some("3h"),
            },
            now,
        )
        .unwrap();
        assert!(!r1.deduplicated);
        assert_eq!(r1.watch.predicate, "resource_queue_le:gpu0:1");

        let r2 = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource_queue_le:gpu0:1",
                intended_item_id: Some(100),
                reason: "updated reason",
                ttl: Some("4h"),
            },
            now,
        )
        .unwrap();
        assert!(r2.deduplicated);
        assert_eq!(r2.watch.id, r1.watch.id);
        assert_eq!(r2.watch.reason, "updated reason");

        // Second distinct watch + cancel one + clear rest
        let r3 = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "merge_queue_le:2",
                intended_item_id: None,
                reason: "rebase risk high",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();
        assert_ne!(r3.watch.id, r1.watch.id);

        let cancelled = cancel_watch(&conn, r1.watch.id, Some("claude")).unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(list_watches(&conn, Some("claude"), Some("armed"), 20).unwrap().len(), 1);

        let cleared = clear_watches(&conn, "claude", None).unwrap();
        assert_eq!(cleared, 1);
        assert!(list_watches(&conn, Some("claude"), Some("armed"), 20).unwrap().is_empty());
    }

    #[test]
    fn watch_collision_arbitration_fires_winner_holds_runner_up_and_tracks_acted() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + ChronoDuration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Give claude higher surplus than codex so claude wins collision arbitration
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=95.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude'",
            params![reset_far, now_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=20.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, now_s],
        )
        .unwrap();

        // Seed 2 queued gpu0 tickets so threshold <= 1 is NOT met initially
        for pid in [1001i64, 1002i64] {
            conn.execute(
                "INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, owner, created_at)
                 VALUES ('[\"gpu0\"]', 'queued', ?1, 1, 'agy', ?2)",
                params![pid, now_s],
            )
            .unwrap();
        }

        let w_codex = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "codex",
                on_predicate: "resource_queue_le:gpu0:1",
                intended_item_id: None,
                reason: "waiting on gpu0 backlog",
                ttl: Some("4h"),
            },
            now,
        )
        .unwrap();
        let w_claude = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource_queue_le:gpu0:1",
                intended_item_id: None,
                reason: "waiting on gpu0 backlog",
                ttl: Some("4h"),
            },
            now,
        )
        .unwrap();

        // Nothing should fire while 2 queued
        let ev0 = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(10)).unwrap();
        assert!(ev0.fired_batches.is_empty());

        // Drain 1 ticket -> queue is now 1 (<= 1): ONLY claude (higher surplus) fires; codex is held!
        conn.execute("UPDATE resource_tickets SET state='released' WHERE pid=1001", []).unwrap();
        let t1 = now + ChronoDuration::seconds(30);
        let ev1 = evaluate_watches_at(&ws, &conn, t1).unwrap();
        assert_eq!(ev1.fired_batches.len(), 1);
        assert_eq!(ev1.fired_batches[0].peer_id, "claude");
        let wake_from: String = conn
            .query_row("SELECT from_peer FROM messages WHERE id = ?1", params![ev1.fired_batches[0].mail_id], |r| r.get(0))
            .unwrap();
        assert_eq!(wake_from, "system", "#700: a wake trigger is sent from system, not operator");
        assert_eq!(ev1.held_by_collision, 1);
        assert_eq!(get_watch(&conn, w_claude.watch.id).unwrap().status, "fired");
        assert_eq!(get_watch(&conn, w_codex.watch.id).unwrap().status, "armed");

        // 2 minutes later (inside 5m collision hold), codex is STILL held
        let ev2 = evaluate_watches_at(&ws, &conn, t1 + ChronoDuration::minutes(2)).unwrap();
        assert!(ev2.fired_batches.is_empty());
        assert_eq!(ev2.held_by_collision, 1);

        // Claude spawns a subagent -> acted_at gets credited automatically!
        let t_act = (t1 + ChronoDuration::minutes(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('claude:s1', 'claude', 'main', 'gpu_worker', 'worker', 'opus', 'go', 'running', ?1, ?1)",
            params![t_act],
        )
        .unwrap();

        // 6 minutes later (past 5m hold), gpu0 is STILL <= 1 so codex now fires AND claude's watch credits acted_at!
        let ev3 = evaluate_watches_at(&ws, &conn, t1 + ChronoDuration::minutes(6)).unwrap();
        assert_eq!(ev3.acted_credited, 1);
        assert_eq!(ev3.fired_batches.len(), 1);
        assert_eq!(ev3.fired_batches[0].peer_id, "codex");
        assert!(get_watch(&conn, w_claude.watch.id).unwrap().acted_at.is_some());
        assert_eq!(get_watch(&conn, w_codex.watch.id).unwrap().status, "fired");

        // Stats reflect 2 fired, 1 acted (50% conversion)
        let stats = watch_stats_at(&conn, t1 + ChronoDuration::minutes(7), 24).unwrap();
        assert_eq!(stats.fired, 2);
        assert_eq!(stats.acted, 1);
        assert_eq!(stats.action_rate_pct, Some(50.0));
    }

    #[test]
    fn watch_predicates_item_job_new_ready_milestone_and_auto_resolve_work() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES (200, 'Blocker', 'feature', 'in_progress', 'p1', 'standard', '', ?1, ?1),
                    (201, 'Intended work', 'task', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES (300, 'build300', 'u300', 'local', 'codex', 200, '/tmp', '[]', 'true', '/tmp/j300.log', '/tmp/j300.exit', 'running', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        let w_item = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "item_change:200:done",
                intended_item_id: Some(201),
                reason: "waiting for #200",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();
        let w_job = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "job_done:300",
                intended_item_id: Some(200),
                reason: "waiting for codex build",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();
        let w_new = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "codex",
                on_predicate: "new_ready_item:cpu-only",
                intended_item_id: None,
                reason: "need new cpu-only ticket",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();

        // While job #300 is still running on item #200 (which is also owned by codex / open),
        // watch #w_job (`job_done:300` with `intended_item_id=200`) MUST stay armed and NOT auto-resolve!
        let ev_mid = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(10)).unwrap();
        assert!(ev_mid.fired_batches.is_empty());
        assert_eq!(
            get_watch(&conn, w_job.watch.id).unwrap().status,
            "armed",
            "job_done watch targeting same item as the running job must stay armed"
        );

        // Active watches section includes both claude watches
        let section = render_active_watches_section(&conn, "claude", now);
        assert!(section.contains("item_change:200:done"));
        assert!(section.contains("job_done:300"));
        assert!(section.contains("peerswarm watch cancel"));

        // Pacing poke body surfaces claude's active wake watches, puts Action Required first,
        // and skips watched item #201 from Ready Open Items when another ready item (#203) exists.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES (203, 'Fresh implementable task', 'feature', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let reset_far = (now + ChronoDuration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=95.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude'",
            params![reset_far, now_s],
        )
        .unwrap();
        let plan = crate::schedule::build_scheduling_poke_plan_at(
            &ws,
            &conn,
            crate::schedule::SchedulingPokeKind::PacingSurplus,
            now,
            None,
        )
        .unwrap();
        assert_eq!(plan.selector_peer.as_deref(), Some("claude"));
        assert!(plan.body.contains("### Your Active Wake Watches (2)"));
        assert!(plan.body.contains("item_change:200:done"));
        assert!(plan.body.contains("peerswarm watch add"));
        assert!(plan.body.contains("#203"), "unwatched ready item #203 should be surfaced:\n{}", plan.body);
        assert!(
            !plan.body.contains("- #201 ["),
            "item #201 parked on an armed watch must be omitted from Ready Open Items:\n{}",
            plan.body
        );

        // If agy starts item #201, claude's watch targeting #201 auto-resolves!
        auto_resolve_watches_for_item_action(&conn, Some("agy"), 201, "item.update", false);
        assert_eq!(get_watch(&conn, w_item.watch.id).unwrap().status, "resolved");

        // Job #300 finishes and a new cpu-only item #202 is created -> both remaining watches fire!
        conn.execute("UPDATE jobs SET status='succeeded', exit_code=0 WHERE id=300", []).unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES (202, 'Fresh CPU task', 'task', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        let ev = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(20)).unwrap();
        assert_eq!(ev.fired_batches.len(), 2);
        assert_eq!(get_watch(&conn, w_job.watch.id).unwrap().status, "fired");
        assert_eq!(get_watch(&conn, w_new.watch.id).unwrap().status, "fired");
    }

    #[test]
    fn watch_eval_fires_while_asking_and_reports_held_reasons() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES (401, 'done401', 'u401', 'local', 'claude', NULL, '/tmp', '[]', 'true', '/tmp/j401.log', '/tmp/j401.exit', 'succeeded', ?1, ?1),
                    (402, 'running402', 'u402', 'local', 'claude', NULL, '/tmp', '[]', 'true', '/tmp/j402.log', '/tmp/j402.exit', 'running', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        let w_job_done = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "job_done:401",
                intended_item_id: None,
                reason: "wait for finished job",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();
        let w_job_running = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "job_done:402",
                intended_item_id: None,
                reason: "wait for still-running job",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();
        let w_res = add_watch_at(
            &ws,
            &conn,
            AddWatchInput {
                peer_id: "claude",
                on_predicate: "resource_queue_le:gpu0:1",
                intended_item_id: None,
                reason: "wait for gpu0",
                ttl: Some("2h"),
            },
            now,
        )
        .unwrap();

        // 1. While breaker is open and status is `asking`, satisfied watches are held with
        //    `breaker_open`, while the still-running job watch is NOT counted as held.
        conn.execute(
            "UPDATE peers SET status='asking', breaker_state='open', breaker_reason='aged mail' WHERE id='claude'",
            [],
        )
        .unwrap();
        let ev_open = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(5)).unwrap();
        assert!(ev_open.fired_batches.is_empty());
        assert_eq!(ev_open.held_by_collision, 0);
        assert_eq!(ev_open.held_reasons.get("breaker_open"), Some(&2));
        assert_eq!(ev_open.held_watches.len(), 2);
        assert!(
            ev_open.held_watches.iter().all(|h| h.watch_id != w_job_running.watch.id),
            "unsatisfied watch must not be counted as held: {:?}",
            ev_open.held_watches
        );
        let open_text = format_watch_eval_text(&ev_open);
        assert!(open_text.contains("held=2 (breaker_open=2)\n"), "{open_text}");
        assert!(
            !open_text.contains("held_by_collision="),
            "text summary should not print collision twice: {open_text}"
        );
        assert!(
            open_text.contains(&format!(
                "watch #{} (claude, job_done:401): breaker_open",
                w_job_done.watch.id
            )),
            "{open_text}"
        );
        let open_json = serde_json::to_value(&ev_open).unwrap();
        assert_eq!(open_json["held_reasons"]["breaker_open"], 2);
        assert_eq!(open_json["held_watches"].as_array().unwrap().len(), 2);
        assert_eq!(open_json["held_by_collision"], 0);

        // 2. Once breaker closes while status remains `asking`, BOTH `job_done` and non-`job_done`
        //    satisfied watches fire cleanly in one batch (no watches silently held or expired).
        conn.execute(
            "UPDATE peers SET status='asking', breaker_state='closed', breaker_reason=NULL WHERE id='claude'",
            [],
        )
        .unwrap();
        let ev_asking = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(10)).unwrap();
        assert_eq!(ev_asking.fired_batches.len(), 1);
        assert_eq!(ev_asking.fired_batches[0].peer_id, "claude");
        let fired_ids: HashSet<i64> = ev_asking.fired_batches[0].watch_ids.iter().copied().collect();
        assert_eq!(fired_ids, HashSet::from([w_job_done.watch.id, w_res.watch.id]));
        assert_eq!(get_watch(&conn, w_job_done.watch.id).unwrap().status, "fired");
        assert_eq!(get_watch(&conn, w_res.watch.id).unwrap().status, "fired");
        assert_eq!(get_watch(&conn, w_job_running.watch.id).unwrap().status, "armed");
        assert!(ev_asking.held_reasons.is_empty());
        assert!(ev_asking.held_watches.is_empty());

        // 3. Job #402 finishes while the previous wake mail is still unacked -> `unread_wake_mail`
        //    is explicitly reported instead of silently skipping.
        //    (Reset breaker_state after step 2's send_mail probed the tmux-less test fixture.)
        conn.execute(
            "UPDATE peers SET status='asking', breaker_state='closed', breaker_reason=NULL WHERE id='claude'",
            [],
        )
        .unwrap();
        conn.execute("UPDATE jobs SET status='succeeded', exit_code=0 WHERE id=402", [])
            .unwrap();
        let ev_unread = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(15)).unwrap();
        assert!(ev_unread.fired_batches.is_empty());
        assert_eq!(ev_unread.held_reasons.get("unread_wake_mail"), Some(&1));
        assert_eq!(ev_unread.held_watches.len(), 1);

        // 4. Ack the wake mail and put claude in `draining` -> `schedule_inactive` reported.
        crate::mail::ack_messages(&conn, &[ev_asking.fired_batches[0].mail_id], Some("claude")).unwrap();
        conn.execute("UPDATE peers SET schedule_state='draining' WHERE id='claude'", [])
            .unwrap();
        let ev_drain = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(20)).unwrap();
        assert!(ev_drain.fired_batches.is_empty());
        assert_eq!(ev_drain.held_reasons.get("schedule_inactive"), Some(&1));

        // 5. Restore active while still `asking` -> `w_job_running` now fires cleanly with held=0.
        conn.execute(
            "UPDATE peers SET schedule_state='active', status='asking', breaker_state='closed' WHERE id='claude'",
            [],
        )
        .unwrap();
        let ev_fire = evaluate_watches_at(&ws, &conn, now + ChronoDuration::seconds(25)).unwrap();
        assert_eq!(ev_fire.fired_batches.len(), 1);
        assert_eq!(ev_fire.fired_batches[0].watch_ids, vec![w_job_running.watch.id]);
        assert!(ev_fire.held_reasons.is_empty());
        assert!(format_watch_eval_text(&ev_fire).contains("held=0\n"));
    }
}
