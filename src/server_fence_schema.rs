//! Item #111 PR 1: v25 SQLite server-lock fence schema, 3-state `resource_lock_catalog`,
//! permanent `main`-schema triggers, immutable ticket mode/catalog-version stamping, and
//! per-lock enforcement refusal hooks.
//!
//! Governing specifications:
//! - `rfc-item111-server-lock-teardown-fencing-r5.md`
//! - `r5-111-112-binding-note.md` (Points 1 & 2)
//! - `r5-111-binding-supplement-1.md`
//! - `r5-111-binding-supplement-2.md` (3-state `enforcement_mode`)
//! - `codex-review-357-r5.md`
//!
//! Design invariants:
//! - Strictly `SCHEMA_VERSION = "25"` (never reuses v24; minimal hook in `src/db.rs`).
//! - Zero `TEMP` table references anywhere in triggers (permanent `main`-schema triggers only).
//! - Explicit 3-state `resource_lock_catalog.enforcement_mode`:
//!   - `'cpu_only'`: `build`, `maxq-build`, `cpu-gate` (and CPU-only configured locks)
//!   - `'unenforced_legacy'`: `kakapo`, `cassowary`, plus all initial v25 server locks
//!     (`gpu0`, `gpu1`, `sparks`, `rhea`, `moa`, `maxq`) until individually promoted by a
//!     reviewed migration — **zero locks are enforced by default at v25**.
//!   - `'enforced_server'`: full v25 `#111` fencing (only via reviewed catalog migration).
//! - Separate unconditional `INSERT`, `UPDATE`, and `DELETE` triggers directly protect
//!   `resource_lock_catalog` from all normal runtime and old-client mutations.
//! - Every `resource_tickets` row is stamped at `INSERT` time with immutable effective
//!   `enforcement_mode` (strictest across all locks in `resources_json`) and `catalog_version`
//!   so later catalog promotions can never reclassify in-flight tickets or deadlock FIFO.

use crate::config::Workspace;
use crate::models::now_iso;
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Supported v25 schema version integer and v25 server-ticket protocol marker.
pub const V25_SCHEMA_VERSION_INT: i64 = 25;
pub const V25_GRANT_PROTOCOL: i64 = 25;

/// Built-in v1 CPU-only locks (R5 §2 + Supplement 2 Rule 1).
pub const DEFAULT_CPU_ONLY_LOCKS: &[&str] = &["build", "maxq-build", "cpu-gate"];

/// Built-in v1 server-capable locks (R5 §2 + Supplement 2 Rules 2-3).
/// Start as `'unenforced_legacy'` in initial v25 migration (zero locks enforced by default);
/// eligible for explicit reviewed promotion to `'enforced_server'`.
pub const DEFAULT_SERVER_CAPABLE_LOCKS: &[&str] =
    &["gpu0", "gpu1", "sparks", "rhea", "moa", "maxq"];

/// Built-in v1 unenforced legacy host locks (Supplement 2 Rule 2: `kakapo`, `cassowary`).
/// Explicitly distinct from unknown lock names; keep normal build-slot and full-host GPU rules.
pub const DEFAULT_UNENFORCED_HOST_LOCKS: &[&str] = &["kakapo", "cassowary"];

/// Return `true` iff `lock_name` (ignoring optional `.lock` suffix) is one of the built-in v25
/// catalog locks (`DEFAULT_CPU_ONLY_LOCKS`, `DEFAULT_SERVER_CAPABLE_LOCKS`, or
/// `DEFAULT_UNENFORCED_HOST_LOCKS`).
pub fn is_builtin_lock(lock_name: &str) -> bool {
    let clean = lock_name.trim().trim_end_matches(".lock");
    DEFAULT_CPU_ONLY_LOCKS.contains(&clean)
        || DEFAULT_SERVER_CAPABLE_LOCKS.contains(&clean)
        || DEFAULT_UNENFORCED_HOST_LOCKS.contains(&clean)
}

/// Built-in v1 registered runners named in enforcement refusals when config leaves
/// `[resources] registered_runners` empty.
pub const DEFAULT_REGISTERED_RUNNERS: &[&str] = &["golden-run"];

// Named permanent main-schema triggers (exported for verification and check-removal mutation tests).
pub const TRG_SCHEMA_META_NO_DOWNGRADE_INSERT: &str = "trg_v25_schema_meta_no_downgrade_insert";
pub const TRG_SCHEMA_META_NO_DOWNGRADE_UPDATE: &str = "trg_v25_schema_meta_no_downgrade_update";
pub const TRG_SCHEMA_META_NO_DELETE: &str = "trg_v25_schema_meta_no_delete";
pub const TRG_LOCK_CATALOG_NO_INSERT: &str = "trg_v25_lock_catalog_no_insert";
pub const TRG_LOCK_CATALOG_NO_UPDATE: &str = "trg_v25_lock_catalog_no_update";
pub const TRG_LOCK_CATALOG_NO_DELETE: &str = "trg_v25_lock_catalog_no_delete";
pub const TRG_LOCK_CATALOG_META_MONOTONE: &str = "trg_v25_lock_catalog_meta_monotone";
pub const TRG_LOCK_CATALOG_META_NO_DELETE: &str = "trg_v25_lock_catalog_meta_no_delete";
pub const TRG_TICKET_INSERT_JSON_SHAPE: &str = "trg_v25_ticket_insert_json_shape";
pub const TRG_TICKET_INSERT_KNOWN_LOCKS: &str = "trg_v25_ticket_insert_known_locks";
pub const TRG_TICKET_INSERT_ENFORCED_PROTOCOL: &str = "trg_v25_ticket_insert_enforced_protocol";
pub const TRG_TICKET_AFTER_INSERT_STAMP_MODE: &str = "trg_v25_ticket_after_insert_stamp_mode";
pub const TRG_TICKET_IMMUTABLE_FIELDS: &str = "trg_v25_ticket_immutable_fields";
pub const TRG_TICKET_MONOTONE_FLAGS: &str = "trg_v25_ticket_monotone_flags";
pub const TRG_ALLOC_INSERT_GUARD: &str = "trg_v25_alloc_insert_guard";
pub const TRG_ALLOC_AFTER_INSERT_EVER_ALLOCATED: &str = "trg_v25_alloc_after_insert_ever_allocated";
pub const TRG_ALLOC_DELETE_GUARD: &str = "trg_v25_alloc_delete_guard";
pub const TRG_TICKET_RELEASE_GUARD: &str = "trg_v25_ticket_release_guard";
pub const TRG_TICKET_NO_DELETE_ACTIVE_SERVER: &str = "trg_v25_ticket_no_delete_active_server";
pub const TRG_SERVER_FENCES_INSERT_GUARD: &str = "trg_v25_server_fences_insert_guard";
pub const TRG_SERVER_FENCES_TRANSITION_GUARD: &str = "trg_v25_server_fences_transition_guard";
pub const TRG_SERVER_FENCES_AFTER_ARMING: &str = "trg_v25_server_fences_after_arming";
pub const TRG_SERVER_FENCES_NO_DELETE: &str = "trg_v25_server_fences_no_delete";

pub const ALL_V25_TRIGGERS: &[&str] = &[
    TRG_SCHEMA_META_NO_DOWNGRADE_INSERT,
    TRG_SCHEMA_META_NO_DOWNGRADE_UPDATE,
    TRG_SCHEMA_META_NO_DELETE,
    TRG_LOCK_CATALOG_NO_INSERT,
    TRG_LOCK_CATALOG_NO_UPDATE,
    TRG_LOCK_CATALOG_NO_DELETE,
    TRG_LOCK_CATALOG_META_MONOTONE,
    TRG_LOCK_CATALOG_META_NO_DELETE,
    TRG_TICKET_INSERT_JSON_SHAPE,
    TRG_TICKET_INSERT_KNOWN_LOCKS,
    TRG_TICKET_INSERT_ENFORCED_PROTOCOL,
    TRG_TICKET_AFTER_INSERT_STAMP_MODE,
    TRG_TICKET_IMMUTABLE_FIELDS,
    TRG_TICKET_MONOTONE_FLAGS,
    TRG_ALLOC_INSERT_GUARD,
    TRG_ALLOC_AFTER_INSERT_EVER_ALLOCATED,
    TRG_ALLOC_DELETE_GUARD,
    TRG_TICKET_RELEASE_GUARD,
    TRG_TICKET_NO_DELETE_ACTIVE_SERVER,
    TRG_SERVER_FENCES_INSERT_GUARD,
    TRG_SERVER_FENCES_TRANSITION_GUARD,
    TRG_SERVER_FENCES_AFTER_ARMING,
    TRG_SERVER_FENCES_NO_DELETE,
];

/// Explicit 3-state lock enforcement mode stored in `resource_lock_catalog` and stamped
/// immutably onto every `resource_tickets` row at `INSERT` time (Supplement 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum LockEnforcementMode {
    CpuOnly,
    UnenforcedLegacy,
    EnforcedServer,
}

impl LockEnforcementMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            LockEnforcementMode::CpuOnly => "cpu_only",
            LockEnforcementMode::UnenforcedLegacy => "unenforced_legacy",
            LockEnforcementMode::EnforcedServer => "enforced_server",
        }
    }

    pub fn from_db_str(raw: &str) -> Result<Self> {
        match raw {
            "cpu_only" => Ok(LockEnforcementMode::CpuOnly),
            "unenforced_legacy" => Ok(LockEnforcementMode::UnenforcedLegacy),
            "enforced_server" => Ok(LockEnforcementMode::EnforcedServer),
            other => bail!("invalid resource_lock_catalog enforcement_mode {:?}", other),
        }
    }

    /// Strictest-mode join: `EnforcedServer > UnenforcedLegacy > CpuOnly`.
    pub const fn strictest(self, other: Self) -> Self {
        match (self, other) {
            (LockEnforcementMode::EnforcedServer, _) | (_, LockEnforcementMode::EnforcedServer) => {
                LockEnforcementMode::EnforcedServer
            }
            (LockEnforcementMode::UnenforcedLegacy, _)
            | (_, LockEnforcementMode::UnenforcedLegacy) => LockEnforcementMode::UnenforcedLegacy,
            (LockEnforcementMode::CpuOnly, LockEnforcementMode::CpuOnly) => {
                LockEnforcementMode::CpuOnly
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerFenceRecord {
    pub ticket_seq: i64,
    pub fence_state: String,
    pub host_contacted: bool,
    pub runner_id: Option<String>,
    pub cleanup_started_at: Option<String>,
    pub cleanup_confirmed_at: Option<String>,
    pub fence_held_alerted_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceInvocationMode {
    Exec,
    Hold,
}

/// Default v1 server-capable classification when `peerswarm.toml` omits `server_capable`.
/// Matches R5 §2 verbatim (`gpu0`, `gpu1`, `sparks`, `rhea`, `moa`, `maxq` = true).
pub fn default_is_server_capable(lock_name: &str) -> bool {
    let clean = lock_name.trim().trim_end_matches(".lock");
    DEFAULT_SERVER_CAPABLE_LOCKS.contains(&clean)
}

/// Initial v25 default `LockEnforcementMode` for a lock name (zero locks enforced by default!).
pub fn default_initial_enforcement_mode(lock_name: &str) -> LockEnforcementMode {
    let clean = lock_name.trim().trim_end_matches(".lock");
    if DEFAULT_CPU_ONLY_LOCKS.contains(&clean) || clean.ends_with("-build") {
        LockEnforcementMode::CpuOnly
    } else {
        LockEnforcementMode::UnenforcedLegacy
    }
}

/// Resolve whether `lock_name` is server-capable under the given workspace config.
pub fn is_lock_server_capable(ws: &Workspace, lock_name: &str) -> bool {
    let clean = lock_name.trim().trim_end_matches(".lock");
    if let Some(def) = ws.config.resources.definitions.get(clean) {
        return def
            .server_capable
            .unwrap_or_else(|| default_is_server_capable(clean));
    }
    default_is_server_capable(clean)
}

/// Resolve whether per-lock enforcement is active in config OR in the DB `resource_lock_catalog`
/// (DEFAULT OFF for all locks at v25!).
///
/// Review #370 `[IMPORTANT 2]`: Fails closed if `peerswarm.toml` sets `server_fence_enforced = true`
/// while the DB `resource_lock_catalog` row is NOT `'enforced_server'`, so config and DB can never
/// silently disagree and let a registered runner execute unfenced.
pub fn is_lock_enforced(ws: &Workspace, conn: &Connection, lock_name: &str) -> Result<bool> {
    let clean = lock_name.trim().trim_end_matches(".lock");
    let config_enforced = is_lock_server_capable(ws, clean)
        && ws
            .config
            .resources
            .definitions
            .get(clean)
            .map(|d| d.server_fence_enforced)
            .unwrap_or(false);
    let db_mode: Option<String> = conn
        .query_row(
            "SELECT enforcement_mode FROM resource_lock_catalog WHERE resource = ?1",
            params![clean],
            |r| r.get(0),
        )
        .optional()?;
    let db_enforced = db_mode.as_deref() == Some(LockEnforcementMode::EnforcedServer.as_str());
    if config_enforced && !db_enforced {
        bail!(
            "refused lock '{}' due to config/DB enforcement mismatch: peerswarm.toml sets \
             server_fence_enforced = true, but resource_lock_catalog currently records \
             enforcement_mode = {:?} (expected 'enforced_server'). Run the reviewed catalog \
             migration before enabling server_fence_enforced in peerswarm.toml so no runner \
             can execute unfenced.",
            clean,
            db_mode.as_deref().unwrap_or("<missing>")
        );
    }
    Ok(db_enforced)
}

/// Fail-closed pre-enqueue validation verifying every canonical lock name exists in
/// `resource_lock_catalog` with a clear user-facing error (Review #370 `[IMPORTANT 5]`,
/// Supplement 1 & 2: unknown lock names are NEVER treated as `'cpu_only'` or `'unenforced_legacy'`).
pub fn validate_locks_in_catalog(conn: &Connection, canonical_locks: &[String]) -> Result<()> {
    for lock in canonical_locks {
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM resource_lock_catalog WHERE resource = ?1 LIMIT 1",
                params![lock],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !exists {
            bail!(
                "unknown resource lock '{}' is not registered in resource_lock_catalog \
                 (define it under [resources.definitions] in peerswarm.toml; unknown lock names \
                 are strictly refused under v25 and are never treated as cpu_only or unenforced_legacy)",
                lock
            );
        }
    }
    Ok(())
}

/// Effective list of registered runners allowed on enforced server-capable locks.
pub fn effective_registered_runners(ws: &Workspace) -> Vec<String> {
    let mut configured: Vec<String> = ws
        .config
        .resources
        .registered_runners
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if configured.is_empty() {
        configured = DEFAULT_REGISTERED_RUNNERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
    }
    configured
}

/// Per-lock enforcement guard (Item #111 R5 §1-§2 + Binding Note Point 2 + Supplement 2).
///
/// Must run BEFORE enqueueing and BEFORE `arming` so unsupported jobs never enter the FIFO queue.
/// Checks BOTH DB `resource_lock_catalog.enforcement_mode = 'enforced_server'` AND workspace
/// config `server_fence_enforced = true`. When neither is enabled (default at v25), this is a no-op.
pub fn validate_server_lock_enforcement(
    ws: &Workspace,
    conn: &Connection,
    canonical_locks: &[String],
    mode: ResourceInvocationMode,
    runner_id: Option<&str>,
) -> Result<()> {
    let mut enforced_locks: Vec<&str> = Vec::new();
    for lock in canonical_locks {
        if is_lock_enforced(ws, conn, lock)? {
            enforced_locks.push(lock.as_str());
        }
    }
    if enforced_locks.is_empty() {
        return Ok(());
    }

    let runners = effective_registered_runners(ws);
    let example_runner = runners
        .first()
        .map(String::as_str)
        .unwrap_or(DEFAULT_REGISTERED_RUNNERS[0]);
    let locks_csv = canonical_locks.join(",");
    let runners_csv = runners.join(", ");

    match mode {
        ResourceInvocationMode::Hold => {
            bail!(
                "refused `peerswarm resource hold` on enforced server-capable lock(s) [{}]: \
                 `hold` is forbidden on enforced server locks in v1 because PeerSwarm must own \
                 launch, test, and confirmed cleanup. Use a registered runner via \
                 `peerswarm resource exec --runner {} --locks {} -- <args>` \
                 (registered runners: {}).",
                enforced_locks.join(", "),
                example_runner,
                locks_csv,
                runners_csv
            );
        }
        ResourceInvocationMode::Exec => {
            let trimmed = runner_id.map(str::trim).filter(|s| !s.is_empty());
            match trimmed {
                Some(id) if runners.iter().any(|r| r == id) => Ok(()),
                Some(id) => {
                    bail!(
                        "refused unregistered runner '{}' for `peerswarm resource exec` on enforced \
                         server-capable lock(s) [{}]: use a registered runner via \
                         `peerswarm resource exec --runner {} --locks {} -- <args>` \
                         (registered runners: {}).",
                        id,
                        enforced_locks.join(", "),
                        example_runner,
                        locks_csv,
                        runners_csv
                    );
                }
                None => {
                    bail!(
                        "refused unregistered `peerswarm resource exec` on enforced server-capable \
                         lock(s) [{}]: arbitrary commands are forbidden on enforced server locks in v1. \
                         Use a registered runner via \
                         `peerswarm resource exec --runner {} --locks {} -- <args>` \
                         (registered runners: {}).",
                        enforced_locks.join(", "),
                        example_runner,
                        locks_csv,
                        runners_csv
                    );
                }
            }
        }
    }
}

/// Check-before-write schema version guard called at the start of `open_db` BEFORE any PRAGMA
/// write, DDL, or `schema_meta` mutation.
///
/// Refuses to open any DB whose `schema_meta.version` is newer than v25 or malformed/non-integer.
pub fn ensure_schema_version_compatible(conn: &Connection) -> Result<()> {
    let has_schema_meta: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'",
            [],
            |_| Ok(true),
        )
        .optional()
        .context("failed checking sqlite_master for schema_meta")?
        .unwrap_or(false);
    if !has_schema_meta {
        return Ok(());
    }
    let raw_version: Option<String> = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'version'",
            [],
            |r| r.get(0),
        )
        .optional()
        .context("failed reading schema_meta.version")?;
    let Some(raw) = raw_version else {
        return Ok(());
    };
    let parsed: i64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!(
            "refusing to open database: malformed schema_meta.version {:?} (expected integer <= {})",
            raw,
            V25_SCHEMA_VERSION_INT
        )
    })?;
    if parsed > V25_SCHEMA_VERSION_INT {
        bail!(
            "refusing to open database with schema version {}: this binary only supports up to schema version {} (upgrade peerswarm before opening this DB)",
            parsed,
            V25_SCHEMA_VERSION_INT
        );
    }
    Ok(())
}

fn ensure_column(conn: &Connection, table: &str, column: &str, col_def: &str) -> Result<()> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let existing: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(|r| r.ok())
        .collect();
    if !existing.iter().any(|c| c.eq_ignore_ascii_case(column)) {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {col_def}"),
            [],
        )?;
    }
    Ok(())
}

const V25_TABLES_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS resource_lock_catalog_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    catalog_version INTEGER NOT NULL DEFAULT 1 CHECK (catalog_version >= 1),
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS resource_lock_catalog (
    resource TEXT PRIMARY KEY,
    canonical_resource TEXT NOT NULL,
    enforcement_mode TEXT NOT NULL CHECK (
        enforcement_mode IN ('cpu_only', 'unenforced_legacy', 'enforced_server')
    ),
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_resource_lock_catalog_canonical
    ON resource_lock_catalog(canonical_resource);

CREATE TABLE IF NOT EXISTS resource_lock_catalog_pools (
    pool_name TEXT NOT NULL,
    member_canonical TEXT NOT NULL,
    PRIMARY KEY (pool_name, member_canonical)
);

CREATE TABLE IF NOT EXISTS server_fences (
    ticket_seq INTEGER PRIMARY KEY REFERENCES resource_tickets(seq) ON DELETE CASCADE,
    fence_state TEXT NOT NULL CHECK (
        fence_state IN (
            'pending_check',
            'arming',
            'armed',
            'cleaning',
            'confirmed_clean',
            'pre_arm_cancelled'
        )
    ),
    host_contacted INTEGER NOT NULL DEFAULT 0 CHECK (host_contacted IN (0, 1)),
    runner_id TEXT,
    cleanup_started_at TEXT,
    cleanup_confirmed_at TEXT,
    fence_held_alerted_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_server_fences_state
    ON server_fences(fence_state, ticket_seq);
"#;

/// Unconditional `INSERT`/`UPDATE`/`DELETE` immutability triggers directly on
/// `resource_lock_catalog`. Dropped and re-installed atomically ONLY inside a reviewed
/// `BEGIN IMMEDIATE` catalog migration transaction.
const V25_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL: &str = r#"
CREATE TRIGGER IF NOT EXISTS trg_v25_lock_catalog_no_insert
BEFORE INSERT ON resource_lock_catalog
BEGIN
    SELECT RAISE(ABORT, 'v25 resource_lock_catalog is immutable at runtime (INSERT forbidden)');
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_lock_catalog_no_update
BEFORE UPDATE ON resource_lock_catalog
BEGIN
    SELECT RAISE(ABORT, 'v25 resource_lock_catalog is immutable at runtime (UPDATE forbidden)');
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_lock_catalog_no_delete
BEFORE DELETE ON resource_lock_catalog
BEGIN
    SELECT RAISE(ABORT, 'v25 resource_lock_catalog is immutable at runtime (DELETE forbidden)');
END;
"#;

const V25_DROP_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL: &str = r#"
DROP TRIGGER IF EXISTS trg_v25_lock_catalog_no_insert;
DROP TRIGGER IF EXISTS trg_v25_lock_catalog_no_update;
DROP TRIGGER IF EXISTS trg_v25_lock_catalog_no_delete;
"#;

const V25_NON_CATALOG_TRIGGERS_SQL: &str = r#"
-- 1. schema_meta version downgrade / tampering / delete guards
CREATE TRIGGER IF NOT EXISTS trg_v25_schema_meta_no_downgrade_insert
BEFORE INSERT ON schema_meta
WHEN NEW.key = 'version'
BEGIN
    SELECT CASE
        WHEN NEW.value IS NULL
          OR NEW.value != CAST(CAST(NEW.value AS INTEGER) AS TEXT)
          OR CAST(NEW.value AS INTEGER) < 25
          OR EXISTS (
              SELECT 1 FROM schema_meta
              WHERE key = 'version'
                AND CAST(value AS INTEGER) > CAST(NEW.value AS INTEGER)
          )
        THEN RAISE(ABORT, 'v25 schema_meta version downgrade or invalid value forbidden')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_schema_meta_no_downgrade_update
BEFORE UPDATE ON schema_meta
WHEN OLD.key = 'version' OR NEW.key = 'version'
BEGIN
    SELECT CASE
        WHEN NEW.key != 'version'
          OR NEW.value IS NULL
          OR NEW.value != CAST(CAST(NEW.value AS INTEGER) AS TEXT)
          OR CAST(NEW.value AS INTEGER) < 25
          OR (OLD.key = 'version' AND CAST(NEW.value AS INTEGER) < CAST(OLD.value AS INTEGER))
        THEN RAISE(ABORT, 'v25 schema_meta version downgrade or key mutation forbidden')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_schema_meta_no_delete
BEFORE DELETE ON schema_meta
WHEN OLD.key = 'version'
BEGIN
    SELECT RAISE(ABORT, 'v25 schema_meta version row cannot be deleted');
END;

-- 2. resource_lock_catalog_meta monotone version guards
CREATE TRIGGER IF NOT EXISTS trg_v25_lock_catalog_meta_monotone
BEFORE UPDATE ON resource_lock_catalog_meta
BEGIN
    SELECT CASE
        WHEN NEW.id != OLD.id
          OR NEW.catalog_version < OLD.catalog_version
          OR NEW.catalog_version < 1
        THEN RAISE(ABORT, 'v25 resource_lock_catalog_meta.catalog_version is monotone')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_lock_catalog_meta_no_delete
BEFORE DELETE ON resource_lock_catalog_meta
BEGIN
    SELECT RAISE(ABORT, 'v25 resource_lock_catalog_meta row cannot be deleted');
END;

-- 3. resource_tickets BEFORE INSERT guards (Supplement 1 + Supplement 2)
CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_insert_json_shape
BEFORE INSERT ON resource_tickets
BEGIN
    SELECT CASE
        WHEN NEW.resources_json IS NULL
          OR json_valid(NEW.resources_json) != 1
          OR json_type(NEW.resources_json) != 'array'
          OR json_array_length(NEW.resources_json) < 1
        THEN RAISE(ABORT, 'v25 resource_tickets.resources_json must be a non-empty JSON array of lock names')
    END;

    SELECT CASE
        WHEN EXISTS (
            SELECT 1
            FROM json_each(NEW.resources_json) AS j
            WHERE j.type != 'text' OR length(trim(j.value)) = 0
        )
        THEN RAISE(ABORT, 'v25 resource_tickets.resources_json elements must be non-empty text lock names')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_insert_known_locks
BEFORE INSERT ON resource_tickets
WHEN NEW.resources_json IS NOT NULL
 AND json_valid(NEW.resources_json) = 1
 AND json_type(NEW.resources_json) = 'array'
BEGIN
    SELECT CASE
        WHEN EXISTS (
            SELECT 1
            FROM json_each(NEW.resources_json) AS j
            WHERE j.type = 'text'
              AND NOT EXISTS (
                  SELECT 1
                  FROM resource_lock_catalog AS c
                  WHERE c.resource = j.value
              )
        )
        THEN RAISE(ABORT, 'v25 resource_tickets contains unknown lock name not in resource_lock_catalog')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_insert_enforced_protocol
BEFORE INSERT ON resource_tickets
WHEN NEW.resources_json IS NOT NULL
 AND json_valid(NEW.resources_json) = 1
 AND json_type(NEW.resources_json) = 'array'
BEGIN
    SELECT CASE
        WHEN NEW.ever_allocated != 0 OR NEW.ever_armed != 0
        THEN RAISE(ABORT, 'v25 resource_tickets must start with ever_allocated = 0 and ever_armed = 0')
    END;

    -- Reject spoofed explicit enforcement_mode on INSERT (must be empty for trigger-stamping or exact match).
    SELECT CASE
        WHEN NEW.enforcement_mode != ''
         AND NEW.enforcement_mode != (
             CASE
                 WHEN EXISTS (
                     SELECT 1
                     FROM json_each(NEW.resources_json) AS j
                     JOIN resource_lock_catalog AS c ON c.resource = j.value
                     WHERE c.enforcement_mode = 'enforced_server'
                 ) THEN 'enforced_server'
                 WHEN EXISTS (
                     SELECT 1
                     FROM json_each(NEW.resources_json) AS j
                     JOIN resource_lock_catalog AS c ON c.resource = j.value
                     WHERE c.enforcement_mode = 'unenforced_legacy'
                 ) THEN 'unenforced_legacy'
                 ELSE 'cpu_only'
             END
         )
        THEN RAISE(ABORT, 'v25 resource_tickets.enforcement_mode does not match resource_lock_catalog')
    END;

    -- Reject spoofed explicit catalog_version on INSERT.
    SELECT CASE
        WHEN NEW.catalog_version != 0
         AND NEW.catalog_version != COALESCE((SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1), 0)
        THEN RAISE(ABORT, 'v25 resource_tickets.catalog_version does not match current catalog_version')
    END;

    -- Strictest-mode mixed-lock rule: if ANY lock in resources_json is 'enforced_server',
    -- require grant_protocol = 25 and valid initial state BEFORE a row is added.
    SELECT CASE
        WHEN EXISTS (
            SELECT 1
            FROM json_each(NEW.resources_json) AS j
            JOIN resource_lock_catalog AS c ON c.resource = j.value
            WHERE c.enforcement_mode = 'enforced_server'
        )
        AND NEW.grant_protocol != 25
        THEN RAISE(ABORT, 'legacy enforced_server ticket enqueue forbidden under v25')
    END;

    SELECT CASE
        WHEN EXISTS (
            SELECT 1
            FROM json_each(NEW.resources_json) AS j
            JOIN resource_lock_catalog AS c ON c.resource = j.value
            WHERE c.enforcement_mode = 'enforced_server'
        )
        AND NEW.state NOT IN ('queued', 'held')
        THEN RAISE(ABORT, 'v25 enforced_server ticket insert requires valid initial state')
    END;
END;

-- Stamp immutable effective strictest enforcement_mode and current catalog_version on INSERT.
CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_after_insert_stamp_mode
AFTER INSERT ON resource_tickets
BEGIN
    UPDATE resource_tickets
       SET enforcement_mode = CASE
               WHEN EXISTS (
                   SELECT 1
                   FROM json_each(NEW.resources_json) AS j
                   JOIN resource_lock_catalog AS c ON c.resource = j.value
                   WHERE c.enforcement_mode = 'enforced_server'
               ) THEN 'enforced_server'
               WHEN EXISTS (
                   SELECT 1
                   FROM json_each(NEW.resources_json) AS j
                   JOIN resource_lock_catalog AS c ON c.resource = j.value
                   WHERE c.enforcement_mode = 'unenforced_legacy'
               ) THEN 'unenforced_legacy'
               ELSE 'cpu_only'
           END,
           catalog_version = (SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1)
     WHERE seq = NEW.seq
       AND (enforcement_mode = '' OR catalog_version = 0);
END;

-- 4. resource_tickets immutability & monotone flag guards
CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_immutable_fields
BEFORE UPDATE ON resource_tickets
BEGIN
    SELECT CASE
        WHEN NEW.grant_protocol != OLD.grant_protocol
        THEN RAISE(ABORT, 'v25 resource_tickets.grant_protocol is immutable')
    END;

    SELECT CASE
        WHEN NEW.resources_json != OLD.resources_json
        THEN RAISE(ABORT, 'v25 resource_tickets.resources_json is immutable')
    END;

    SELECT CASE
        WHEN OLD.enforcement_mode != '' AND NEW.enforcement_mode != OLD.enforcement_mode
        THEN RAISE(ABORT, 'v25 resource_tickets.enforcement_mode is immutable after insert')
    END;

    SELECT CASE
        WHEN OLD.enforcement_mode = ''
         AND NEW.enforcement_mode NOT IN ('cpu_only', 'unenforced_legacy', 'enforced_server')
        THEN RAISE(ABORT, 'v25 resource_tickets.enforcement_mode stamp must be a valid 3-state mode')
    END;

    SELECT CASE
        WHEN OLD.catalog_version != 0 AND NEW.catalog_version != OLD.catalog_version
        THEN RAISE(ABORT, 'v25 resource_tickets.catalog_version is immutable after insert')
    END;

    SELECT CASE
        WHEN OLD.catalog_version = 0
         AND NEW.catalog_version != COALESCE((SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1), 0)
        THEN RAISE(ABORT, 'v25 resource_tickets.catalog_version stamp must match current catalog_version')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_monotone_flags
BEFORE UPDATE OF ever_allocated, ever_armed ON resource_tickets
BEGIN
    SELECT CASE
        WHEN NEW.ever_allocated NOT IN (0, 1)
          OR (OLD.ever_allocated = 1 AND NEW.ever_allocated != 1)
        THEN RAISE(ABORT, 'v25 resource_tickets.ever_allocated is monotone (0 -> 1 only)')
    END;

    SELECT CASE
        WHEN NEW.ever_armed NOT IN (0, 1)
          OR (OLD.ever_armed = 1 AND NEW.ever_armed != 1)
        THEN RAISE(ABORT, 'v25 resource_tickets.ever_armed is monotone (0 -> 1 only)')
    END;
END;

-- 5. resource_allocations INSERT / AFTER INSERT / DELETE guards
-- Uses the ticket's immutable stamped enforcement_mode so:
-- - In-flight tickets created before a lock promotion finish cleanly without FIFO deadlock.
-- - Mixed tickets stamped 'enforced_server' protect EVERY lock in the ticket (including
--   co-requested 'cpu_only' / 'unenforced_legacy' locks) against partial or early release!
CREATE TRIGGER IF NOT EXISTS trg_v25_alloc_insert_guard
BEFORE INSERT ON resource_allocations
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM resource_lock_catalog AS c WHERE c.resource = NEW.resource
        )
        THEN RAISE(ABORT, 'v25 resource_allocations references unknown lock not in resource_lock_catalog')
    END;

    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM resource_tickets AS t
            WHERE t.seq = NEW.ticket_seq
              AND t.state IN ('queued', 'held')
        )
        THEN RAISE(ABORT, 'v25 resource_allocations requires active ticket state')
    END;

    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1
            FROM resource_tickets AS t,
                 json_each(t.resources_json) AS j
            JOIN resource_lock_catalog AS ct ON ct.resource = j.value
            JOIN resource_lock_catalog AS ca ON ca.resource = NEW.resource
            WHERE t.seq = NEW.ticket_seq
              AND ct.canonical_resource = ca.canonical_resource
        )
        THEN RAISE(ABORT, 'v25 resource_allocations resource must match ticket resources_json')
    END;

    SELECT CASE
        WHEN EXISTS (
            SELECT 1 FROM resource_tickets AS t
            WHERE t.seq = NEW.ticket_seq
              AND t.enforcement_mode = 'enforced_server'
              AND t.grant_protocol != 25
        )
        THEN RAISE(ABORT, 'v25 enforced_server allocation requires grant_protocol = 25')
    END;

    SELECT CASE
        WHEN EXISTS (
            SELECT 1 FROM resource_tickets AS t
            WHERE t.seq = NEW.ticket_seq
              AND t.enforcement_mode = 'enforced_server'
        )
        AND EXISTS (
            SELECT 1 FROM server_fences AS f
            WHERE f.ticket_seq = NEW.ticket_seq
              AND f.fence_state IN ('pre_arm_cancelled', 'confirmed_clean')
        )
        THEN RAISE(ABORT, 'v25 enforced_server allocation refused for terminal server_fences state')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_alloc_after_insert_ever_allocated
AFTER INSERT ON resource_allocations
BEGIN
    UPDATE resource_tickets
       SET ever_allocated = 1
     WHERE seq = NEW.ticket_seq
       AND ever_allocated = 0;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_alloc_delete_guard
BEFORE DELETE ON resource_allocations
WHEN EXISTS (
    SELECT 1 FROM resource_tickets AS t
    WHERE t.seq = OLD.ticket_seq
      AND t.enforcement_mode = 'enforced_server'
) OR EXISTS (
    SELECT 1 FROM server_fences AS f
    WHERE f.ticket_seq = OLD.ticket_seq
)
BEGIN
    SELECT CASE
        WHEN NOT (
            (
                (SELECT ever_armed FROM resource_tickets WHERE seq = OLD.ticket_seq) = 0
                AND EXISTS (
                    SELECT 1 FROM server_fences AS f
                    WHERE f.ticket_seq = OLD.ticket_seq
                      AND f.fence_state = 'pre_arm_cancelled'
                      AND f.host_contacted = 0
                )
            )
            OR EXISTS (
                SELECT 1 FROM server_fences AS f
                WHERE f.ticket_seq = OLD.ticket_seq
                  AND f.fence_state = 'confirmed_clean'
                  AND f.cleanup_confirmed_at IS NOT NULL
            )
        )
        THEN RAISE(ABORT, 'v25 enforced_server allocation delete forbidden without pre_arm_cancelled or confirmed_clean fence')
    END;
END;

-- 6. resource_tickets state transition / release / delete guards
CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_release_guard
BEFORE UPDATE OF state ON resource_tickets
WHEN NEW.state != OLD.state
 AND (
     OLD.enforcement_mode = 'enforced_server'
     OR EXISTS (
         SELECT 1 FROM server_fences AS f WHERE f.ticket_seq = OLD.seq
     )
 )
BEGIN
    SELECT CASE
        WHEN OLD.state = 'held' AND NEW.state = 'queued'
        THEN RAISE(ABORT, 'v25 enforced_server ticket cannot revert from held to queued')
    END;

    SELECT CASE
        WHEN OLD.state NOT IN ('queued', 'held')
        THEN RAISE(ABORT, 'v25 terminal enforced_server ticket cannot reopen')
    END;

    SELECT CASE
        WHEN OLD.state = 'queued' AND NEW.state = 'held' AND OLD.grant_protocol != 25
        THEN RAISE(ABORT, 'v25 enforced_server ticket grant requires grant_protocol = 25')
    END;

    SELECT CASE
        WHEN NEW.state NOT IN ('queued', 'held')
         AND NOT (
             -- Path A: queued, never allocated, never armed, no allocations, no active fence
             (
                 OLD.state = 'queued'
                 AND OLD.ever_allocated = 0
                 AND OLD.ever_armed = 0
                 AND NOT EXISTS (
                     SELECT 1 FROM resource_allocations WHERE ticket_seq = OLD.seq
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM server_fences
                     WHERE ticket_seq = OLD.seq AND fence_state != 'pre_arm_cancelled'
                 )
             )
             -- Path B: allocated in pending_check, cancelled atomically via pre_arm_cancel
             OR (
                 OLD.ever_armed = 0
                 AND NOT EXISTS (
                     SELECT 1 FROM resource_allocations WHERE ticket_seq = OLD.seq
                 )
                 AND EXISTS (
                     SELECT 1 FROM server_fences AS f
                     WHERE f.ticket_seq = OLD.seq
                       AND f.fence_state = 'pre_arm_cancelled'
                       AND f.host_contacted = 0
                 )
             )
             -- Path C: armed / post-arm, confirmed clean with timestamp and ALL allocations removed
             OR (
                 NOT EXISTS (
                     SELECT 1 FROM resource_allocations WHERE ticket_seq = OLD.seq
                 )
                 AND EXISTS (
                     SELECT 1 FROM server_fences AS f
                     WHERE f.ticket_seq = OLD.seq
                       AND f.fence_state = 'confirmed_clean'
                       AND f.cleanup_confirmed_at IS NOT NULL
                 )
             )
         )
        THEN RAISE(ABORT, 'v25 enforced_server ticket release forbidden without queued-unallocated, pre_arm_cancelled, or confirmed_clean state')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_ticket_no_delete_active_server
BEFORE DELETE ON resource_tickets
WHEN OLD.enforcement_mode = 'enforced_server'
  OR EXISTS (SELECT 1 FROM server_fences WHERE ticket_seq = OLD.seq)
BEGIN
    SELECT CASE
        WHEN OLD.state != 'released'
          OR EXISTS (SELECT 1 FROM resource_allocations WHERE ticket_seq = OLD.seq)
          OR (
              OLD.ever_armed = 1
              AND NOT EXISTS (
                  SELECT 1 FROM server_fences
                  WHERE ticket_seq = OLD.seq
                    AND fence_state = 'confirmed_clean'
                    AND cleanup_confirmed_at IS NOT NULL
              )
          )
        THEN RAISE(ABORT, 'v25 active or uncleaned enforced_server ticket cannot be deleted')
    END;
END;

-- 7. server_fences state-machine & mutual-exclusion guards
CREATE TRIGGER IF NOT EXISTS trg_v25_server_fences_insert_guard
BEFORE INSERT ON server_fences
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM resource_tickets
            WHERE seq = NEW.ticket_seq
              AND grant_protocol = 25
              AND enforcement_mode = 'enforced_server'
        )
        THEN RAISE(ABORT, 'v25 server_fences row requires grant_protocol = 25 enforced_server ticket')
    END;

    SELECT CASE
        WHEN NEW.fence_state != 'pending_check'
          OR NEW.host_contacted != 0
          OR NEW.cleanup_started_at IS NOT NULL
          OR NEW.cleanup_confirmed_at IS NOT NULL
        THEN RAISE(ABORT, 'v25 server_fences row must initialize in pending_check with host_contacted = 0')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_server_fences_transition_guard
BEFORE UPDATE ON server_fences
BEGIN
    SELECT CASE
        WHEN NEW.ticket_seq != OLD.ticket_seq
        THEN RAISE(ABORT, 'v25 server_fences.ticket_seq is immutable')
    END;

    SELECT CASE
        WHEN OLD.host_contacted = 1 AND NEW.host_contacted != 1
        THEN RAISE(ABORT, 'v25 server_fences.host_contacted is monotone (0 -> 1 only)')
    END;

    SELECT CASE
        WHEN OLD.fence_state = NEW.fence_state THEN
            CASE
                WHEN OLD.fence_state IN ('pre_arm_cancelled', 'confirmed_clean')
                THEN RAISE(ABORT, 'v25 terminal server_fences state is immutable')
                WHEN OLD.fence_state = 'cleaning' AND NEW.cleanup_started_at IS NULL
                THEN RAISE(ABORT, 'v25 cleaning state requires cleanup_started_at')
                WHEN OLD.fence_state = 'pending_check' AND NEW.host_contacted != 0
                THEN RAISE(ABORT, 'v25 pending_check cannot mark host_contacted without entering arming')
                ELSE NULL
            END
        WHEN OLD.fence_state = 'pending_check' AND NEW.fence_state = 'pre_arm_cancelled' THEN
            CASE
                WHEN OLD.host_contacted != 0
                  OR NEW.host_contacted != 0
                  OR COALESCE((SELECT ever_armed FROM resource_tickets WHERE seq = OLD.ticket_seq), 1) != 0
                  OR COALESCE((SELECT state FROM resource_tickets WHERE seq = OLD.ticket_seq), '') != 'held'
                THEN RAISE(ABORT, 'v25 pre_arm_cancelled requires held, never-armed, uncontacted pending_check ticket')
                ELSE NULL
            END
        WHEN OLD.fence_state = 'pending_check' AND NEW.fence_state = 'arming' THEN
            CASE
                WHEN COALESCE((SELECT state FROM resource_tickets WHERE seq = OLD.ticket_seq), '') != 'held'
                  OR NOT EXISTS (
                      SELECT 1 FROM resource_allocations WHERE ticket_seq = OLD.ticket_seq
                  )
                THEN RAISE(ABORT, 'v25 arming requires held ticket with active resource_allocations')
                ELSE NULL
            END
        WHEN OLD.fence_state = 'arming' AND NEW.fence_state = 'armed' THEN NULL
        WHEN OLD.fence_state IN ('arming', 'armed') AND NEW.fence_state = 'cleaning' THEN
            CASE
                WHEN NEW.cleanup_started_at IS NULL
                THEN RAISE(ABORT, 'v25 cleaning transition requires cleanup_started_at')
                ELSE NULL
            END
        WHEN OLD.fence_state = 'cleaning' AND NEW.fence_state = 'confirmed_clean' THEN
            CASE
                WHEN NEW.cleanup_started_at IS NULL OR NEW.cleanup_confirmed_at IS NULL
                THEN RAISE(ABORT, 'v25 confirmed_clean transition requires cleanup_started_at and cleanup_confirmed_at')
                ELSE NULL
            END
        ELSE RAISE(ABORT, 'v25 illegal server_fences state transition')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_server_fences_after_arming
AFTER UPDATE OF fence_state ON server_fences
WHEN NEW.fence_state = 'arming'
BEGIN
    UPDATE resource_tickets
       SET ever_armed = 1
     WHERE seq = NEW.ticket_seq
       AND ever_armed = 0;
END;

CREATE TRIGGER IF NOT EXISTS trg_v25_server_fences_no_delete
BEFORE DELETE ON server_fences
WHEN OLD.fence_state NOT IN ('confirmed_clean', 'pre_arm_cancelled')
  OR EXISTS (
      SELECT 1 FROM resource_tickets
      WHERE seq = OLD.ticket_seq
        AND state != 'released'
  )
BEGIN
    SELECT RAISE(ABORT, 'v25 active or unreleased server_fences rows cannot be deleted');
END;
"#;

/// Apply the v25 server-lock fencing schema additions, default 3-state `resource_lock_catalog`
/// seed (with ZERO locks enforced by default), and all permanent `main`-schema triggers.
/// Called from `db::open_db`.
pub fn apply_v25_schema(conn: &Connection) -> Result<()> {
    ensure_column(
        conn,
        "resource_tickets",
        "grant_protocol",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column(
        conn,
        "resource_tickets",
        "ever_allocated",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column(
        conn,
        "resource_tickets",
        "ever_armed",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column(conn, "resource_tickets", "cancel_reason", "TEXT")?;
    ensure_column(
        conn,
        "resource_tickets",
        "enforcement_mode",
        "TEXT NOT NULL DEFAULT ''",
    )?;
    ensure_column(
        conn,
        "resource_tickets",
        "catalog_version",
        "INTEGER NOT NULL DEFAULT 0",
    )?;

    conn.execute_batch(V25_TABLES_SQL)?;
    ensure_column(conn, "server_fences", "fence_held_alerted_at", "TEXT")?;
    let now = now_iso();
    conn.execute(
        "INSERT OR IGNORE INTO resource_lock_catalog_meta (id, catalog_version, updated_at)
         VALUES (1, 1, ?1)",
        params![now],
    )?;

    // Seed default built-in locks only if any default lock is missing (avoids unnecessary DDL on
    // subsequent opens once already seeded).
    seed_default_lock_catalog_if_missing(conn)?;
    // Review #370 `[BLOCKER]`: Backfill pre-v25 `resource_tickets` rows (`enforcement_mode`,
    // `catalog_version`, and `ever_allocated`) BEFORE installing v25 immutability triggers so
    // any open `queued` or `held` tickets from a pre-v25 DB can still be granted/released cleanly!
    backfill_legacy_tickets_before_triggers(conn)?;
    conn.execute_batch(V25_NON_CATALOG_TRIGGERS_SQL)?;
    conn.execute_batch(V25_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
    Ok(())
}

/// Backfill pre-v25 `resource_tickets` rows that still have `enforcement_mode = ''` or
/// `catalog_version = 0` (and `ever_allocated = 0` on already-allocated/granted tickets)
/// BEFORE v25 immutability triggers are installed (Review #370 `[BLOCKER]`).
fn backfill_legacy_tickets_before_triggers(conn: &Connection) -> Result<()> {
    let needs_backfill: bool = conn
        .query_row(
            "SELECT 1 FROM resource_tickets
              WHERE enforcement_mode = ''
                 OR catalog_version = 0
                 OR (
                     ever_allocated = 0
                     AND (
                         granted_at IS NOT NULL
                         OR EXISTS (
                             SELECT 1 FROM resource_allocations WHERE ticket_seq = resource_tickets.seq
                         )
                     )
                 )
              LIMIT 1",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !needs_backfill {
        return Ok(());
    }

    conn.execute_batch(
        "UPDATE resource_tickets
            SET enforcement_mode = CASE
                    WHEN enforcement_mode != '' THEN enforcement_mode
                    WHEN resources_json IS NOT NULL
                     AND json_valid(resources_json) = 1
                     AND json_type(resources_json) = 'array'
                     AND json_array_length(resources_json) > 0
                     AND NOT EXISTS (
                         SELECT 1
                         FROM json_each(resources_json) AS j
                         WHERE j.type != 'text'
                            OR NOT EXISTS (
                                SELECT 1
                                FROM resource_lock_catalog AS c
                                WHERE c.resource = j.value
                                  AND c.enforcement_mode = 'cpu_only'
                            )
                     ) THEN 'cpu_only'
                    ELSE 'unenforced_legacy'
                END,
                catalog_version = CASE
                    WHEN catalog_version != 0 THEN catalog_version
                    ELSE (SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1)
                END,
                ever_allocated = CASE
                    WHEN ever_allocated != 0 THEN ever_allocated
                    WHEN granted_at IS NOT NULL
                      OR EXISTS (
                          SELECT 1 FROM resource_allocations WHERE ticket_seq = resource_tickets.seq
                      ) THEN 1
                    ELSE 0
                END
          WHERE enforcement_mode = ''
             OR catalog_version = 0
             OR (
                 ever_allocated = 0
                 AND (
                     granted_at IS NOT NULL
                     OR EXISTS (
                         SELECT 1 FROM resource_allocations WHERE ticket_seq = resource_tickets.seq
                     )
                 )
             );",
    )?;
    Ok(())
}

fn default_seed_entries() -> Vec<(String, String, LockEnforcementMode)> {
    let mut rows = Vec::new();
    for &lock in DEFAULT_CPU_ONLY_LOCKS {
        rows.push((lock.to_string(), lock.to_string(), LockEnforcementMode::CpuOnly));
        rows.push((
            format!("{lock}.lock"),
            lock.to_string(),
            LockEnforcementMode::CpuOnly,
        ));
    }
    for &lock in DEFAULT_SERVER_CAPABLE_LOCKS
        .iter()
        .chain(DEFAULT_UNENFORCED_HOST_LOCKS.iter())
    {
        rows.push((
            lock.to_string(),
            lock.to_string(),
            LockEnforcementMode::UnenforcedLegacy,
        ));
        rows.push((
            format!("{lock}.lock"),
            lock.to_string(),
            LockEnforcementMode::UnenforcedLegacy,
        ));
    }
    rows
}

fn seed_default_lock_catalog_if_missing(conn: &Connection) -> Result<()> {
    let defaults = default_seed_entries();
    let existing: BTreeSet<String> = {
        let mut stmt = conn.prepare("SELECT resource FROM resource_lock_catalog")?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .filter_map(|r| r.ok())
            .collect();
        rows
    };
    let missing: Vec<(String, String, LockEnforcementMode)> = defaults
        .into_iter()
        .filter(|(name, _, _)| !existing.contains(name))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }

    let now = now_iso();
    conn.execute_batch("BEGIN IMMEDIATE;")?;
    let res = (|| -> Result<()> {
        conn.execute_batch(V25_DROP_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
        for (name, canon, mode) in missing {
            conn.execute(
                "INSERT OR IGNORE INTO resource_lock_catalog
                    (resource, canonical_resource, enforcement_mode, updated_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![name, canon, mode.as_str(), now],
            )?;
        }
        conn.execute_batch(V25_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
        Ok(())
    })();
    match res {
        Ok(()) => {
            conn.execute_batch("COMMIT;")?;
            Ok(())
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(err)
        }
    }
}

struct CatalogSyncPlan {
    missing_rows: Vec<(String, String, LockEnforcementMode)>,
    missing_edges: Vec<(String, String)>,
    pool_upgrades: Vec<(String, LockEnforcementMode)>,
}

impl CatalogSyncPlan {
    fn is_noop(&self) -> bool {
        self.missing_rows.is_empty()
            && self.missing_edges.is_empty()
            && self.pool_upgrades.is_empty()
    }
}

fn compute_catalog_sync_plan(conn: &Connection, ws: &Workspace) -> Result<CatalogSyncPlan> {
    let mut existing_modes: BTreeMap<String, LockEnforcementMode> = BTreeMap::new();
    {
        let mut stmt =
            conn.prepare("SELECT resource, enforcement_mode FROM resource_lock_catalog")?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (name, mode_s) = row?;
            if let Ok(m) = LockEnforcementMode::from_db_str(&mode_s) {
                existing_modes.insert(name, m);
            }
        }
    }

    // Build canonical lock initial mode map (never promotes to `enforced_server` automatically!).
    let mut canonical_modes: BTreeMap<String, LockEnforcementMode> = BTreeMap::new();
    for &lock in DEFAULT_CPU_ONLY_LOCKS {
        let mode = existing_modes
            .get(lock)
            .copied()
            .unwrap_or(LockEnforcementMode::CpuOnly);
        canonical_modes.insert(lock.to_string(), mode);
    }
    for &lock in DEFAULT_SERVER_CAPABLE_LOCKS
        .iter()
        .chain(DEFAULT_UNENFORCED_HOST_LOCKS.iter())
    {
        let mode = existing_modes
            .get(lock)
            .copied()
            .unwrap_or(LockEnforcementMode::UnenforcedLegacy);
        canonical_modes.insert(lock.to_string(), mode);
    }
    for name in &ws.config.resources.order {
        let clean = name.trim().trim_end_matches(".lock").to_string();
        if clean.is_empty() {
            continue;
        }
        canonical_modes.entry(clean.clone()).or_insert_with(|| {
            existing_modes
                .get(&clean)
                .copied()
                .unwrap_or_else(|| default_initial_enforcement_mode(&clean))
        });
    }
    for (name, def) in &ws.config.resources.definitions {
        let clean = name.trim().trim_end_matches(".lock").to_string();
        if clean.is_empty() {
            continue;
        }
        let initial_mode = if let Some(existing) = existing_modes.get(&clean).copied() {
            existing
        } else if let Some(sc) = def.server_capable {
            if sc {
                LockEnforcementMode::UnenforcedLegacy
            } else {
                LockEnforcementMode::CpuOnly
            }
        } else if DEFAULT_CPU_ONLY_LOCKS.contains(&clean.as_str())
            || clean.ends_with("-build")
            || def.default_build_jobs.is_some()
        {
            LockEnforcementMode::CpuOnly
        } else {
            LockEnforcementMode::UnenforcedLegacy
        };
        canonical_modes.insert(clean, initial_mode);
    }

    let mut desired: BTreeMap<String, (String, LockEnforcementMode)> = BTreeMap::new();
    for (canon, &mode) in &canonical_modes {
        desired.insert(canon.clone(), (canon.clone(), mode));
        desired.insert(format!("{canon}.lock"), (canon.clone(), mode));
    }

    // Host aliases (e.g. `oliver` -> `maxq`)
    for (alias_raw, target_raw) in &ws.config.telemetry.host_aliases {
        let alias = alias_raw.trim().trim_end_matches(".lock").to_string();
        let target = target_raw.trim().trim_end_matches(".lock").to_string();
        if alias.is_empty() || target.is_empty() || canonical_modes.contains_key(&alias) {
            continue;
        }
        if let Some(&mode) = canonical_modes.get(&target) {
            desired.insert(alias.clone(), (target.clone(), mode));
            desired.insert(format!("{alias}.lock"), (target.clone(), mode));
        }
    }

    // Resource pools (strictest mode across members + fallback) + pool membership tracking
    let mut pool_edges: Vec<(String, String)> = Vec::new();
    let mut pool_upgrades: Vec<(String, LockEnforcementMode)> = Vec::new();
    for (pool_raw, pool_def) in &ws.config.resources.pools {
        let pool = pool_raw.trim().trim_end_matches(".lock").to_string();
        if pool.is_empty() || canonical_modes.contains_key(&pool) {
            continue;
        }
        let mut strictest = LockEnforcementMode::CpuOnly;
        for m in pool_def.members.iter().chain(pool_def.fallback.iter()) {
            let clean_m = m.trim().trim_end_matches(".lock").to_string();
            if clean_m.is_empty() {
                continue;
            }
            let m_mode = canonical_modes
                .get(&clean_m)
                .copied()
                .unwrap_or_else(|| default_initial_enforcement_mode(&clean_m));
            strictest = strictest.strictest(m_mode);
            pool_edges.push((pool.clone(), clean_m));
        }
        if let Some(existing) = existing_modes.get(&pool).copied() {
            // Review #370 `[IMPORTANT 6]`: if a stricter member (e.g., an already-migrated
            // `enforced_server` lock) was added to an existing pool, upgrade the pool's mode to
            // `max(current, new_strictest)` atomically in the same transaction (never downgrade!).
            let upgraded = existing.strictest(strictest);
            if upgraded != existing {
                pool_upgrades.push((pool.clone(), upgraded));
            }
            desired.insert(pool.clone(), (pool.clone(), upgraded));
            desired.insert(format!("{pool}.lock"), (pool.clone(), upgraded));
        } else {
            desired.insert(pool.clone(), (pool.clone(), strictest));
            desired.insert(format!("{pool}.lock"), (pool.clone(), strictest));
        }
    }

    let missing_rows: Vec<(String, String, LockEnforcementMode)> = desired
        .into_iter()
        .filter(|(name, _)| !existing_modes.contains_key(name))
        .map(|(name, (canon, mode))| (name, canon, mode))
        .collect();

    let existing_edges: BTreeSet<(String, String)> = {
        let mut stmt =
            conn.prepare("SELECT pool_name, member_canonical FROM resource_lock_catalog_pools")?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .filter_map(|r| r.ok())
            .collect();
        rows
    };
    let missing_edges: Vec<(String, String)> = pool_edges
        .into_iter()
        .filter(|e| !existing_edges.contains(e))
        .collect();

    Ok(CatalogSyncPlan {
        missing_rows,
        missing_edges,
        pool_upgrades,
    })
}

/// Synchronize any not-yet-cataloged workspace lock names, `.lock` aliases, host aliases, and
/// pool names from `ws.config` into `resource_lock_catalog` inside a single `BEGIN IMMEDIATE`
/// transaction.
///
/// Review #378 `[IMPORTANT 4]`: Fast-path checks read-only first to avoid acquiring a write lock
/// when already in sync, then opens `BEGIN IMMEDIATE` and recomputes ALL `SELECT`s and diffs
/// strictly inside `tx` before any write to eliminate TOCTOU races against concurrent migrations.
pub fn sync_resource_lock_catalog(conn: &mut Connection, ws: &Workspace) -> Result<()> {
    if compute_catalog_sync_plan(conn, ws)?.is_noop() {
        return Ok(());
    }

    let now = now_iso();
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let plan = compute_catalog_sync_plan(&tx, ws)?;
    if plan.is_noop() {
        tx.commit()?;
        return Ok(());
    }
    for (pool, member) in plan.missing_edges {
        tx.execute(
            "INSERT OR IGNORE INTO resource_lock_catalog_pools (pool_name, member_canonical)
             VALUES (?1, ?2)",
            params![pool, member],
        )?;
    }
    if !plan.missing_rows.is_empty() || !plan.pool_upgrades.is_empty() {
        tx.execute_batch(V25_DROP_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
        for (name, canon, mode) in plan.missing_rows {
            tx.execute(
                "INSERT OR IGNORE INTO resource_lock_catalog
                    (resource, canonical_resource, enforcement_mode, updated_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![name, canon, mode.as_str(), now],
            )?;
        }
        for (pool, upgraded_mode) in plan.pool_upgrades {
            tx.execute(
                "UPDATE resource_lock_catalog
                    SET enforcement_mode = ?1,
                        updated_at = ?2
                  WHERE canonical_resource = ?3",
                params![upgraded_mode.as_str(), now, pool],
            )?;
        }
        tx.execute(
            "UPDATE resource_lock_catalog_meta
                SET catalog_version = catalog_version + 1,
                    updated_at = ?1
              WHERE id = 1",
            params![now],
        )?;
        tx.execute_batch(V25_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
    }
    tx.commit()?;
    Ok(())
}

/// Controlled, reviewed catalog migration helper: atomically transitions `canonical_lock` (and all
/// its aliases / pools referencing it) to `new_mode`, increments `catalog_version`, and re-arms
/// all 3 `resource_lock_catalog` immutability triggers inside one `BEGIN IMMEDIATE` transaction.
///
/// Safety invariants enforced before committing:
/// - Rejects unknown locks not present in `resource_lock_catalog`.
/// - Rejects promoting built-in CPU-only locks (`build`, `maxq-build`, `cpu-gate`) to `enforced_server`.
/// - Rejects downgrading from `enforced_server` while any active (non-released) `enforced_server`
///   ticket or allocation references `canonical_lock`.
/// - Existing in-flight tickets keep their immutable stamped `enforcement_mode` and `catalog_version`
///   so promotions never reclassify or deadlock in-flight FIFO work!
pub fn migrate_lock_enforcement_mode(
    conn: &mut Connection,
    canonical_lock: &str,
    new_mode: LockEnforcementMode,
) -> Result<i64> {
    let clean = canonical_lock.trim().trim_end_matches(".lock");
    if clean.is_empty() {
        bail!("cannot migrate empty lock name");
    }
    if new_mode == LockEnforcementMode::EnforcedServer && DEFAULT_CPU_ONLY_LOCKS.contains(&clean) {
        bail!(
            "refusing to promote built-in CPU-only lock '{}' to 'enforced_server'",
            clean
        );
    }

    let now = now_iso();
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Review #378 `[IMPORTANT 3]`: pool enforcement modes are ALWAYS derived solely from their
    // member locks' strictest mode — refuse direct migration on pool names!
    let is_pool: bool = tx
        .query_row(
            "SELECT 1 FROM resource_lock_catalog_pools WHERE pool_name = ?1 LIMIT 1",
            params![clean],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if is_pool {
        bail!(
            "refusing to migrate resource pool '{}' directly: pool enforcement_mode is derived \
             automatically from its member locks' strictest mode (migrate a member lock instead)",
            clean
        );
    }
    let cur_mode_str: Option<String> = tx
        .query_row(
            "SELECT enforcement_mode FROM resource_lock_catalog WHERE resource = ?1 AND canonical_resource = ?1",
            params![clean],
            |r| r.get(0),
        )
        .optional()?;
    let Some(cur_mode_str) = cur_mode_str else {
        bail!(
            "cannot migrate lock '{}': not found as canonical lock in resource_lock_catalog",
            clean
        );
    };
    let cur_mode = LockEnforcementMode::from_db_str(&cur_mode_str)?;
    if cur_mode == LockEnforcementMode::EnforcedServer
        && new_mode != LockEnforcementMode::EnforcedServer
    {
        // Review #370 `[IMPORTANT 3]`: count active enforced_server tickets referencing EITHER
        // `clean` (or its aliases) OR any pool in `resource_lock_catalog_pools` containing `clean`!
        let active_enforced: i64 = tx.query_row(
            "SELECT COUNT(*)
               FROM resource_tickets AS t
              WHERE t.state != 'released'
                AND t.enforcement_mode = 'enforced_server'
                AND EXISTS (
                    SELECT 1
                    FROM json_each(t.resources_json) AS j
                    JOIN resource_lock_catalog AS c ON c.resource = j.value
                    WHERE c.canonical_resource = ?1
                       OR c.canonical_resource IN (
                           SELECT p.pool_name
                           FROM resource_lock_catalog_pools AS p
                           WHERE p.member_canonical = ?1
                       )
                )",
            params![clean],
            |r| r.get(0),
        )?;
        if active_enforced > 0 {
            bail!(
                "refusing to downgrade lock '{}' from 'enforced_server' to '{}': {} active enforced_server ticket(s) still reference it (directly or via a pool)",
                clean,
                new_mode.as_str(),
                active_enforced
            );
        }
    }

    tx.execute_batch(V25_DROP_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
    tx.execute(
        "UPDATE resource_lock_catalog
            SET enforcement_mode = ?1,
                updated_at = ?2
          WHERE canonical_resource = ?3",
        params![new_mode.as_str(), now, clean],
    )?;

    // Recompute any pools referencing `clean` using strictest mode across their members.
    let affected_pools: Vec<String> = {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT pool_name FROM resource_lock_catalog_pools WHERE member_canonical = ?1",
        )?;
        let rows = stmt
            .query_map(params![clean], |r| r.get::<_, String>(0))?
            .filter_map(|r| r.ok())
            .collect();
        rows
    };
    for pool in affected_pools {
        let members: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT member_canonical FROM resource_lock_catalog_pools WHERE pool_name = ?1",
            )?;
            let rows = stmt
                .query_map(params![pool], |r| r.get::<_, String>(0))?
                .filter_map(|r| r.ok())
                .collect();
            rows
        };
        let mut strictest = LockEnforcementMode::CpuOnly;
        for m in members {
            let m_mode: Option<String> = tx
                .query_row(
                    "SELECT enforcement_mode FROM resource_lock_catalog WHERE resource = ?1",
                    params![m],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(ms) = m_mode {
                strictest = strictest.strictest(LockEnforcementMode::from_db_str(&ms)?);
            }
        }
        tx.execute(
            "UPDATE resource_lock_catalog
                SET enforcement_mode = ?1,
                    updated_at = ?2
              WHERE canonical_resource = ?3",
            params![strictest.as_str(), now, pool],
        )?;
    }

    tx.execute(
        "UPDATE resource_lock_catalog_meta
            SET catalog_version = catalog_version + 1,
                updated_at = ?1
          WHERE id = 1",
        params![now],
    )?;
    let new_ver: i64 = tx.query_row(
        "SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    tx.execute_batch(V25_LOCK_CATALOG_IMMUTABILITY_TRIGGERS_SQL)?;
    tx.commit()?;
    Ok(new_ver)
}

/// Read current `resource_lock_catalog_meta.catalog_version`.
pub fn current_catalog_version(conn: &Connection) -> Result<i64> {
    let ver: i64 = conn.query_row(
        "SELECT catalog_version FROM resource_lock_catalog_meta WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    Ok(ver)
}

/// Read the immutable stamped `enforcement_mode` of ticket `seq` in SQLite.
pub fn ticket_enforcement_mode_in_db(conn: &Connection, seq: i64) -> Result<Option<LockEnforcementMode>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT enforcement_mode FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()?;
    match raw {
        Some(s) if !s.is_empty() => Ok(Some(LockEnforcementMode::from_db_str(&s)?)),
        _ => Ok(None),
    }
}

/// Return `true` iff ticket `seq` is subject to full `#111` fencing (stamped `'enforced_server'`
/// OR has a `server_fences` row).
pub fn is_ticket_enforced_server_in_db(conn: &Connection, seq: i64) -> Result<bool> {
    if ticket_enforcement_mode_in_db(conn, seq)? == Some(LockEnforcementMode::EnforcedServer) {
        return Ok(true);
    }
    let has_fence: bool = conn
        .query_row(
            "SELECT 1 FROM server_fences WHERE ticket_seq = ?1 LIMIT 1",
            params![seq],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    Ok(has_fence)
}

/// Load a ticket's `server_fences` record, if present.
pub fn get_server_fence(conn: &Connection, seq: i64) -> Result<Option<ServerFenceRecord>> {
    let row = conn
        .query_row(
            "SELECT ticket_seq, fence_state, host_contacted, runner_id,
                    cleanup_started_at, cleanup_confirmed_at, fence_held_alerted_at,
                    created_at, updated_at
               FROM server_fences
              WHERE ticket_seq = ?1",
            params![seq],
            |r| {
                Ok(ServerFenceRecord {
                    ticket_seq: r.get(0)?,
                    fence_state: r.get(1)?,
                    host_contacted: r.get::<_, i64>(2)? != 0,
                    runner_id: r.get(3)?,
                    cleanup_started_at: r.get(4)?,
                    cleanup_confirmed_at: r.get(5)?,
                    fence_held_alerted_at: r.get(6)?,
                    created_at: r.get(7)?,
                    updated_at: r.get(8)?,
                })
            },
        )
        .optional()?;
    Ok(row)
}
