//! Disk alarms. Only the collector samples or sends. GET ages the saved result
//! even if the collector or external telemetry writer has stopped.
use crate::{config::Workspace, db, push, usage};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::Path, time::Duration};

const KEY: &str = "storage_alerts_v1";
const META_PERCENT: f64 = 90.;
const UNALLOCATED: u64 = 2 << 20;
const GIB: u64 = 1 << 30;
const FRESH: i64 = 180_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    pub enabled: bool,
    pub default_gib: u32,
    pub host_gib: BTreeMap<String, u32>,
    pub mount_gib: BTreeMap<String, BTreeMap<String, u32>>,
    pub cooldown_secs: u32,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_gib: 400,
            host_gib: Default::default(),
            mount_gib: Default::default(),
            cooldown_secs: 900,
        }
    }
}

impl StorageConfig {
    fn threshold(&self, host: &str, mount: &str) -> u64 {
        let gib = self
            .mount_gib
            .get(host)
            .and_then(|m| m.get(mount))
            .copied()
            .or_else(|| self.host_gib.get(host).copied())
            .unwrap_or(self.default_gib);
        u64::from(gib) * GIB
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct Metadata {
    percent: f64,
    unallocated: u64,
}

// For a single full-partition local btrfs filesystem. Match kernel device
// names only, never open a reported mount or run a command. disk_total
// includes DUP copies. Device size is an estimate of filesystem size (512
// byte sectors), so include alignment slack around the 1 MiB cliff.
fn btrfs(sys: &Path, mountinfo: &str) -> BTreeMap<String, Metadata> {
    fn read(p: &Path) -> Option<u64> {
        fs::read_to_string(p).ok()?.trim().parse().ok()
    }
    fn one(root: &Path) -> Option<(String, Metadata)> {
        let mut info = fs::read_dir(root.join("devinfo")).ok()?;
        let entry = info.next()?.ok()?;
        if info.next().is_some() || read(&entry.path().join("missing"))? != 0 {
            return None;
        }
        let mut devices = fs::read_dir(root.join("devices")).ok()?;
        let dev = devices.next()?.ok()?;
        if devices.next().is_some() {
            return None;
        }
        let mut unallocated = read(&dev.path().join("size"))?.checked_mul(512)?;
        let alloc = root.join("allocation");
        for pool in ["metadata", "system", "data"] {
            unallocated = unallocated.checked_sub(read(&alloc.join(pool).join("disk_total"))?)?;
        }
        let used = read(&alloc.join("metadata/bytes_used"))?;
        let total = read(&alloc.join("metadata/total_bytes"))?;
        if total == 0 || used > total {
            return None;
        }
        Some((
            dev.file_name().into_string().ok()?,
            Metadata {
                percent: used as f64 * 100.0 / total as f64,
                unallocated,
            },
        ))
    }
    let devices: BTreeMap<_, _> = fs::read_dir(sys)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|d| one(&d.path()))
        .collect();
    mountinfo
        .lines()
        .filter_map(|line| {
            let (fields, source) = line.split_once(" - btrfs /dev/")?;
            Some((
                fields.split_whitespace().nth(4)?.to_owned(),
                *devices.get(source.split_whitespace().next()?)?,
            ))
        })
        .collect()
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Saved {
    last_error: Option<i64>,
    updated: Option<i64>,
    mounts: Vec<Mount>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Mount {
    discovered: bool,
    edge: i64,
    pending_since: Option<i64>,
    host: String,
    mount: String,
    observed: Option<i64>,
    since: Option<i64>,
    free: Option<u64>,
    metadata: Option<Metadata>,
    reasons: Vec<String>,
    // A candidate must survive a second distinct, fresh sample.
    candidate: Option<bool>,
    alarm: bool,
    last_alarm: Option<i64>,
    pending: Option<i64>,
    tried: Option<i64>,
}

fn load(conn: &Connection) -> Result<Saved> {
    let raw: Option<String> = conn
        .query_row("SELECT value FROM schema_meta WHERE key=?1", [KEY], |r| {
            r.get(0)
        })
        .optional()?;
    Ok(match raw {
        Some(raw) => serde_json::from_str(&raw)?,
        None => Saved::default(),
    })
}

fn iso(ms: Option<i64>) -> Option<DateTime<Utc>> {
    ms.and_then(DateTime::from_timestamp_millis)
}

fn view(cfg: &StorageConfig, saved: Saved, now: i64) -> Value {
    let mounts: Vec<_> = saved
        .mounts
        .iter()
        .map(|m| {
            let state = match m.observed {
                None => "unknown",
                Some(t) if !(0..=FRESH).contains(&now.saturating_sub(t)) => "stale",
                _ if m.free.is_none()
                    || (m.candidate.is_none()
                        && m.metadata.is_none()
                        && m.reasons.iter().any(|r| r == "btrfs_metadata")) =>
                {
                    "unknown"
                }
                _ if !m.reasons.is_empty() => "low",
                _ => "healthy",
            };
            json!({"host":m.host,"mount":m.mount,"state":state,"reasons":m.reasons,
            "free_bytes":m.free,"threshold_bytes":cfg.threshold(&m.host,&m.mount),
            "since":iso(m.since),"metadata_threshold_percent":m.metadata.map(|_| META_PERCENT),
            "observed_at":iso(m.observed),"metadata_percent":m.metadata.map(|b| b.percent),
            "unallocated_threshold_bytes":m.metadata.map(|_| UNALLOCATED),
            "unallocated_bytes":m.metadata.map(|b| b.unallocated)})
        })
        .collect();
    json!({"enabled":cfg.enabled,"updated_at":iso(saved.updated),"mounts":mounts})
}

pub fn status(ws: &Workspace, conn: &Connection) -> Result<Value> {
    let cfg = &ws.config.alerts.storage;
    Ok(view(
        cfg,
        if cfg.enabled {
            let mut saved = load(conn)?;
            saved.mounts = coverage(ws, saved.mounts, &Disks::new(), "");
            saved
        } else {
            Saved::default()
        },
        Utc::now().timestamp_millis(),
    ))
}

pub(crate) fn valid_mount(mount: &str) -> bool {
    mount.starts_with('/')
        && (mount == "/" || !mount.ends_with('/'))
        && mount.len() <= 256
        && !mount.chars().any(char::is_control)
}

struct Reading {
    ts: i64,
    free: Option<u64>,
}
type Disks = BTreeMap<(String, String), Reading>;

fn samples(ws: &Workspace, now: i64) -> Result<Disks> {
    let Some(path) = &ws.config.telemetry.external_gpu_db else {
        return Ok(Disks::new());
    };
    let ext = Connection::open_with_flags(
        usage::expand_tilde(path),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    ext.busy_timeout(Duration::from_millis(250))?;
    // The primary key starts with ts. Never scan history or round to the
    // dashboard's tenths of a GiB. A NULL sample must supersede an older one.
    let mut stmt = ext.prepare("SELECT host,path,ts,available,total FROM disk_samples WHERE ts BETWEEN ?1 AND ?2 ORDER BY ts")?;
    let mut out = Disks::new();
    let mut rows = stmt.query([now - FRESH, now])?;
    while let Some(r) = rows.next()? {
        let raw: String = r.get(0)?;
        let host = ws.canonicalize_host_name(&raw);
        let mount: String = r.get(1)?;
        if !valid_mount(&mount) {
            continue;
        }
        let free = r
            .get::<_, f64>(3)
            .ok()
            .zip(r.get::<_, f64>(4).ok())
            .filter(|(f, t)| *t > 0. && t.is_finite() && *f >= 0. && f <= t)
            .map(|(f, _)| (f * GIB as f64).round() as u64);
        out.insert(
            (host, mount),
            Reading {
                ts: r.get(2)?,
                free,
            },
        );
    }
    Ok(out)
}

impl Mount {
    fn observe(
        &mut self,
        cfg: &StorageConfig,
        reading: Reading,
        metadata: Option<Metadata>,
        now: i64,
    ) {
        if self.observed.is_some_and(|t| reading.ts <= t) {
            return;
        }
        if self
            .observed
            .is_none_or(|t| reading.ts.saturating_sub(t) > FRESH)
        {
            self.candidate = None;
        }
        self.observed = Some(reading.ts);
        self.metadata = metadata;
        self.free = reading.free;
        let Some(free) = reading.free else {
            self.candidate = None;
            return;
        };
        let mut reasons = Vec::new();
        if free < cfg.threshold(&self.host, &self.mount) {
            reasons.push("free_space".to_owned());
        }
        if metadata.is_some_and(|m| m.percent >= META_PERCENT && m.unallocated <= UNALLOCATED) {
            reasons.push("btrfs_metadata".to_owned());
        } else if metadata.is_none() && self.reasons.iter().any(|s| s == "btrfs_metadata") {
            // A failed sysfs read is not evidence of recovery.
            if reasons.is_empty() {
                self.candidate = None;
                return;
            }
            reasons.push("btrfs_metadata".to_owned());
        }
        let low = !reasons.is_empty();
        if low {
            self.since.get_or_insert(reading.ts);
        } else if !self.alarm {
            self.since = None;
        }
        if low || !self.alarm {
            self.reasons = reasons;
        }
        let confirmed = self.candidate.replace(low) == Some(low);
        if !confirmed || low == self.alarm {
            return;
        }
        if low {
            if self
                .last_alarm
                .is_some_and(|t| now.saturating_sub(t) < i64::from(cfg.cooldown_secs) * 1000)
            {
                return;
            }
            self.last_alarm = Some(now);
        } else {
            self.reasons.clear();
            self.since = None;
        }
        self.alarm = low;
        self.edge = now.max(self.edge.saturating_add(1));
        self.pending = Some(self.edge);
        self.pending_since = Some(now);
        self.tried = None;
    }

    fn ack_key(&self) -> String {
        format!("{KEY}:{}:{}", self.host, self.mount)
    }

    fn notification(
        &mut self,
        conn: &Connection,
        cfg: &StorageConfig,
        now: i64,
    ) -> Option<(String, String, String, i64)> {
        let id = self.pending?;
        let key = self.ack_key();
        if now.saturating_sub(self.pending_since.unwrap_or(id)) >= 86_400_000
            || db::get_meta(conn, &key).and_then(|v| v.parse::<i64>().ok()) == Some(id)
        {
            self.pending = None;
            return None;
        }
        let free = self.free?;
        if !(0..=FRESH).contains(&now.saturating_sub(self.observed?))
            || self.candidate != Some(self.alarm)
            || self.tried.is_some_and(|t| now.saturating_sub(t) < 300_000)
        {
            return None;
        }
        self.tried = Some(now);
        let title = if self.alarm {
            "Storage low"
        } else {
            "Storage recovered"
        };
        let mut body = format!(
            "{} {}: {:.2} GiB free (threshold {} GiB)",
            self.host,
            self.mount,
            free as f64 / GIB as f64,
            cfg.threshold(&self.host, &self.mount) / GIB
        );
        if let Some(m) = self.metadata {
            body.push_str(&format!(
                ", btrfs metadata {:.1}%, {:.1} MiB unallocated",
                m.percent,
                m.unallocated as f64 / 1048576.
            ));
        }
        Some((title.to_owned(), body, key, id))
    }
}

fn step(
    ws: &Workspace,
    prev: Saved,
    mut disks: Disks,
    local: BTreeMap<String, Metadata>,
    mountinfo: &str,
    now: i64,
) -> Saved {
    let cfg = &ws.config.alerts.storage;
    let mut mounts = coverage(ws, prev.mounts, &disks, mountinfo);
    for m in &mut mounts {
        if let Some(r) = disks.remove(&(m.host.clone(), m.mount.clone())) {
            let b = if local_host(ws, &m.host)
                && ws.canonical_host_name.as_deref() == Some(m.host.as_str())
            {
                local.get(&m.mount).copied()
            } else {
                None
            };
            m.observe(cfg, r, b, now);
        } else {
            m.candidate = None;
        }
    }
    Saved {
        updated: Some(now),
        last_error: prev.last_error,
        mounts,
    }
}

// GET also fills in configured mounts before the first collector pass.
fn coverage(ws: &Workspace, previous: Vec<Mount>, disks: &Disks, mountinfo: &str) -> Vec<Mount> {
    let cfg = &ws.config.alerts.storage;
    let mut mounts: BTreeMap<_, _> = previous
        .into_iter()
        .map(|m| ((m.host.clone(), m.mount.clone()), m))
        .collect();
    let mut wanted = std::collections::BTreeSet::new();
    for h in ws
        .config
        .remote_hosts
        .iter()
        .map(|r| &r.host)
        .chain(cfg.host_gib.keys())
        .chain(
            ws.config
                .telemetry
                .primary_disk_paths
                .keys()
                .filter(|h| local_host(ws, h)),
        )
    {
        let path = ws
            .config
            .telemetry
            .primary_disk_paths
            .get(h)
            .map_or("/", String::as_str);
        wanted.insert((h.clone(), path.to_owned()));
    }
    for (h, paths) in &cfg.mount_gib {
        wanted.extend(paths.keys().map(|m| (h.clone(), m.clone())));
    }
    // Explicit mounts always get a row. Suppress automatically discovered
    // aliases of the same local device, including btrfs subvolumes.
    let devices: BTreeMap<_, _> = mountinfo
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let dev = fields.nth(2)?;
            let path = fields.nth(1)?;
            Some((path, dev))
        })
        .collect();
    let mut seen = std::collections::BTreeSet::new();
    let mut discovered = std::collections::BTreeSet::new();
    for key in wanted
        .iter()
        .chain(disks.keys())
        .chain(mounts.iter().filter(|(_, m)| m.discovered).map(|(k, _)| k))
    {
        if !local_host(ws, &key.0)
            || devices
                .get(key.1.as_str())
                .is_some_and(|dev| !seen.insert(*dev))
        {
            continue;
        }
        if !wanted.contains(key) {
            discovered.insert(key.clone());
        }
    }
    wanted.extend(discovered.iter().cloned());
    wanted
        .into_iter()
        .map(|key| {
            let mut row = mounts.remove(&key).unwrap_or_else(|| Mount {
                host: key.0.clone(),
                mount: key.1.clone(),
                ..Default::default()
            });
            row.discovered = discovered.contains(&key);
            row
        })
        .collect()
}

// The DB's local alias describes the telemetry producer. A collector running
// elsewhere must neither enroll that machine's secondary disks nor attach
// its own sysfs readings to the producer.
fn local_host(ws: &Workspace, host: &str) -> bool {
    let local = ws.canonicalize_host_name("local");
    let producer = if local == "local" {
        ws.canonical_host_name.as_deref()
    } else {
        Some(local.as_str())
    };
    (producer == Some(host) || host == "local")
        && !ws
            .config
            .remote_hosts
            .iter()
            .any(|r| ws.canonicalize_host_name(&r.host) == host)
}

pub fn evaluate(ws: &Workspace, conn: &Connection) -> Result<()> {
    let cfg = &ws.config.alerts.storage;
    if !cfg.enabled {
        return Ok(());
    }
    let now = Utc::now().timestamp_millis();
    let due = |s: &Saved| {
        s.updated
            .is_none_or(|t| !(0..15_000).contains(&now.saturating_sub(t)))
    };
    if !due(&load(conn)?) {
        return Ok(());
    }
    let disks = samples(ws, now);
    let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let metadata = btrfs(Path::new("/sys/fs/btrfs"), &mountinfo);
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let mut saved = load(&tx)?;
    if !due(&saved) {
        return Ok(());
    }
    let disks = match disks {
        Ok(disks) => disks,
        Err(err) => {
            let log = saved
                .last_error
                .is_none_or(|t| !(0..300_000).contains(&now.saturating_sub(t)));
            if log {
                saved.last_error = Some(now);
            }
            saved.updated = Some(now);
            db::set_meta(&tx, KEY, &serde_json::to_string(&saved)?)?;
            tx.commit()?;
            if log {
                db::append_swarm_log(
                    ws,
                    "WARN",
                    "storage",
                    &format!("Disk samples unavailable: {err}"),
                );
            }
            return Ok(());
        }
    };
    let mut next = step(ws, saved, disks, metadata, &mountinfo, now);
    let send: Vec<_> = next
        .mounts
        .iter_mut()
        .filter_map(|m| m.notification(&tx, cfg, now))
        .collect();
    db::set_meta(&tx, KEY, &serde_json::to_string(&next)?)?;
    tx.commit()?;
    // Persist before dispatch. A crash or failed push leaves one retryable
    // edge per mount. A later edge supersedes an unacknowledged one.
    for (title, body, key, id) in send {
        let copy = ws.clone();
        push::notify_async_then(
            ws,
            title,
            body,
            "/".into(),
            format!("peerswarm-storage-{key}"),
            None,
            move |result| {
                if result.is_some_and(|r| r.attempted == 0 || r.delivered > 0) {
                    let _ = db::open_existing_workspace_db(&copy)
                        .and_then(|c| db::set_meta(&c, &key, &id.to_string()));
                }
            },
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE schema_meta(key TEXT PRIMARY KEY,value TEXT)")
            .unwrap();
        c
    }

    #[test]
    fn distinct_samples_alarms_restart_ack_recovery_and_cooldown() {
        let mut cfg = StorageConfig::default();
        cfg.mount_gib
            .insert("station".into(), BTreeMap::from([("/data".into(), 600)]));
        let conn = database();
        let mut m = Mount {
            host: "station".into(),
            mount: "/data".into(),
            ..Default::default()
        };
        let observe = |m: &mut Mount, ts, gib| {
            m.observe(
                &cfg,
                Reading {
                    ts,
                    free: Some(gib * GIB),
                },
                None,
                ts,
            )
        };
        observe(&mut m, 100, 599u64);
        observe(&mut m, 100, 599);
        assert!(!m.alarm);
        observe(&mut m, 200, 598);
        let (title, body, key, id) = m.notification(&conn, &cfg, 200).unwrap();
        assert_eq!(title, "Storage low");
        assert!(body.contains("station /data: 598.00 GiB free (threshold 600 GiB)"));
        let saved = Saved {
            mounts: vec![m],
            updated: Some(200),
            ..Default::default()
        };
        db::set_meta(&conn, KEY, &serde_json::to_string(&saved).unwrap()).unwrap();
        let status = view(&cfg, load(&conn).unwrap(), 200 + FRESH + 1);
        let row = &status["mounts"][0];
        assert_eq!(row["state"], "stale");
        assert_eq!(row["reasons"], json!(["free_space"]));
        assert_eq!(row["since"], json!(iso(Some(100))));
        let mut m = load(&conn).unwrap().mounts.remove(0);
        assert!(m.notification(&conn, &cfg, 201).is_none());
        observe(&mut m, 305_000, 550);
        assert!(m.notification(&conn, &cfg, 305_000).is_some());
        db::set_meta(&conn, &key, &id.to_string()).unwrap();
        assert!(m.notification(&conn, &cfg, 305_001).is_none());
        assert!(m.pending.is_none());
        observe(&mut m, 310_000, 600);
        m.observe(
            &cfg,
            Reading {
                ts: 320_000,
                free: None,
            },
            None,
            320_000,
        );
        observe(&mut m, 330_000, 600);
        assert!(m.alarm);
        observe(&mut m, 340_000, 601);
        assert!(!m.alarm);
        assert!(m.since.is_none());
        assert_eq!(
            m.notification(&conn, &cfg, 340_000).unwrap().0,
            "Storage recovered"
        );
        observe(&mut m, 350_000, 599);
        observe(&mut m, 360_000, 599);
        assert!(!m.alarm);
        observe(&mut m, 910_000, 599);
        observe(&mut m, 920_000, 599);
        assert!(m.alarm);
    }

    #[test]
    fn metadata_needs_both_signals_and_missing_sysfs_never_clears() {
        let tmp = tempfile::tempdir().unwrap();
        for (path, val) in [
            ("devices/nvme1n1p1/size", 8192),
            ("devinfo/1/missing", 0),
            ("allocation/metadata/bytes_used", 90),
            ("allocation/metadata/total_bytes", 100),
            ("allocation/metadata/disk_total", 1048576),
            ("allocation/system/disk_total", 1048576),
            ("allocation/data/disk_total", 1048576),
        ] {
            let file = tmp.path().join("fsid").join(path);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, val.to_string()).unwrap();
        }
        let disks = btrfs(
            tmp.path(),
            "255 45 0:48 / /data rw - btrfs /dev/nvme1n1p1 rw",
        );
        let b = disks["/data"];
        assert_eq!(b.unallocated, 1048576);
        let info = "255 45 0:48 / /data rw - btrfs /dev/nvme1n1p1 rw";
        fs::write(tmp.path().join("fsid/devinfo/1/missing"), "1").unwrap();
        assert!(btrfs(tmp.path(), info).is_empty());
        fs::write(tmp.path().join("fsid/devinfo/1/missing"), "0").unwrap();
        fs::create_dir(tmp.path().join("fsid/devinfo/2")).unwrap();
        assert!(btrfs(tmp.path(), info).is_empty());
        fs::create_dir(tmp.path().join("fsid/devices/nvme2n1p1")).unwrap();
        assert!(btrfs(tmp.path(), info).is_empty());
        let cfg = StorageConfig::default();
        let mut incident = Mount::default();
        incident.observe(
            &cfg,
            Reading {
                ts: 1,
                free: Some(700 * GIB),
            },
            Some(b),
            1,
        );
        for ts in [2, 3] {
            incident.observe(&cfg, Reading { ts, free: Some(0) }, None, ts);
        }
        assert!(incident.alarm);
        assert_eq!(incident.free, Some(0));
        assert_eq!(incident.reasons, ["free_space", "btrfs_metadata"]);
        let conn = database();
        assert!(incident.notification(&conn, &cfg, 2).is_none());
        assert!(incident
            .notification(&conn, &cfg, 3)
            .unwrap()
            .1
            .contains("0.00 GiB"));
        assert!(incident.notification(&conn, &cfg, 86_400_003).is_none());
        assert!(incident.pending.is_none());
        let mut m = Mount::default();
        let mut sample = |ts, metadata| {
            m.observe(
                &StorageConfig::default(),
                Reading {
                    ts,
                    free: Some(700 * GIB),
                },
                metadata,
                ts,
            );
            m.alarm
        };
        assert!(!sample(
            1,
            Some(Metadata {
                unallocated: GIB,
                ..b
            })
        ));
        assert!(!sample(2, Some(Metadata { percent: 89., ..b })));
        assert!(!sample(3, Some(b)));
        assert!(sample(4, Some(b)));
        assert!(sample(5, None));
        assert!(sample(6, None));
        assert_eq!(m.reasons, ["btrfs_metadata"]);
    }

    #[test]
    fn read_only_disk_samples_aliases_scope_and_missing_coverage() {
        let tmp = tempfile::tempdir().unwrap();
        let ext = tmp.path().join("external.db");
        fs::write(
            tmp.path().join("peerswarm.toml"),
            format!(
                r#"
[project]
name="storage"
master="agy"
integration_branch="dev"
state_dir="peerswarm.state"
[peers.agy]
cli="agy"
vendor="google"
model="gemini-4-neon-xhigh"
[telemetry]
external_gpu_db="{}"
host_aliases={{ local="station", remote="compute" }}
primary_disk_paths={{compute="/data",station="/"}}
[[remote_hosts]]
host="compute"
[[remote_hosts]]
host="other"
[alerts.storage]
enabled=true
host_gib={{compute=450}}
[alerts.storage.mount_gib.station]
"/data"=620
"#,
                ext.display()
            ),
        )
        .unwrap();
        let mut ws = Workspace::discover(Some(tmp.path())).unwrap();
        ws.canonical_host_name = Some("compute".to_owned());
        let cfg = &ws.config.alerts.storage;
        assert_eq!(cfg.threshold("compute", "/data"), 450 * GIB);
        assert_eq!(cfg.threshold("station", "/data"), 620 * GIB);
        assert_eq!(cfg.threshold("other", "/"), 400 * GIB);
        Connection::open(&ext).unwrap().execute_batch("CREATE TABLE disk_samples(ts INTEGER,host TEXT,path TEXT,available REAL,total REAL);
        INSERT INTO disk_samples VALUES(10,'remote','/',42,62),(10,'remote','/data',800,2000),
        (20,'remote','/data',NULL,2000),(30,'local','/data',619.999,7200),
        (31,'local','/data',700,7200),(30,'local','/',400,3700);").unwrap();
        let saved = step(
            &ws,
            Saved::default(),
            samples(&ws, 30).unwrap(),
            BTreeMap::from([(
                "/data".into(),
                Metadata {
                    percent: 98.,
                    unallocated: 0,
                },
            )]),
            "",
            30,
        );
        let conn = database();
        let cold = status(&ws, &conn).unwrap();
        assert!(cold["updated_at"].is_null());
        let expected = cold["mounts"].as_array().unwrap();
        assert_eq!(expected.len(), 4);
        assert!(expected.iter().all(|row| row["state"] == "unknown"));
        db::set_meta(&conn, KEY, &serde_json::to_string(&saved).unwrap()).unwrap();
        let aged = status(&ws, &conn).unwrap();
        assert_eq!(aged["mounts"][2]["state"], "stale");
        assert_eq!(aged["mounts"][2]["free_bytes"], 400 * GIB);
        assert_eq!(aged["mounts"][3]["state"], "stale");
        assert_eq!(aged["mounts"][3]["reasons"], json!(["free_space"]));
        let status = view(cfg, saved, 30);
        let rows = status["mounts"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0]["mount"], "/data");
        assert_eq!(rows[0]["state"], "unknown");
        assert_eq!(rows[1]["host"], "other");
        assert_eq!(rows[1]["state"], "unknown");
        assert_eq!(rows[2]["state"], "healthy");
        assert_eq!(rows[3]["state"], "low");
        assert!(rows.iter().all(|r| r["metadata_percent"].is_null()));
        // A redundant alias loses to the explicitly configured path.
        let mut input = samples(&ws, 30).unwrap();
        input.insert(
            ("station".into(), "/alias".into()),
            Reading {
                ts: 30,
                free: Some(0),
            },
        );
        let info =
            "1 2 0:45 / /data rw - btrfs /dev/vda rw\n2 2 0:45 /sub /alias rw - btrfs /dev/vda rw";
        let mounts = coverage(&ws, Vec::new(), &input, info);
        assert_eq!(mounts.len(), 4);
        assert!(!mounts.iter().any(|m| m.mount == "/alias"));
        ws.config.alerts.storage.mount_gib.clear();
        let pruned = coverage(&ws, mounts, &Disks::new(), "");
        assert!(!pruned
            .iter()
            .any(|m| m.mount == "/data" && m.host == "station"));
        let path = tmp.path().join("peerswarm.toml");
        let original = fs::read_to_string(&path).unwrap();
        let base = original.split("[alerts.storage]").next().unwrap();
        for rule in [
            "default_gib=0",
            "host_gib={remote=10}",
            "host_gib={local=10}",
            "host_gib={other=0}",
            "host_gib={'x:y'=1}",
            "host_gib={''=1}",
            "host_gib={'a b'=1}",
            "mount_gib={station={'/x'=0}}",
            "mount_gib={station={'/x/'=1}}",
            "mount_gib={station={'x'=1}}",
        ] {
            fs::write(&path, format!("{base}[alerts.storage]\n{rule}\n")).unwrap();
            assert!(Workspace::discover(Some(tmp.path())).is_err(), "{rule}");
        }
        assert!(!valid_mount("/a\nb"));
        assert!(!valid_mount(&format!("/{}", "x".repeat(256))));
    }
}
