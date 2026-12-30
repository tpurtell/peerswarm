//! Disk alarms. Only the collector samples or sends. GET ages the saved result
//! even if the collector or external telemetry writer has stopped.
use crate::{config::Workspace, db, push, usage};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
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
            .unwrap_or(if (host, mount) == ("raptor", "/mnt/fast8t") {
                600
            } else {
                self.default_gib
            });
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
struct Saved {
    updated: Option<i64>,
    mounts: Vec<Mount>,
}

#[derive(Default, Serialize, Deserialize)]
struct Mount {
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
                _ if m.free.is_none() => "unknown",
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
            saved.mounts = coverage(ws, saved.mounts, &Disks::new());
            saved
        } else {
            Saved::default()
        },
        Utc::now().timestamp_millis(),
    ))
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
    let ext =
        Connection::open_with_flags(usage::expand_tilde(path), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    ext.busy_timeout(Duration::from_millis(250))?;
    // The primary key starts with ts. Never scan history or round to the
    // dashboard's tenths of a GiB. A NULL sample must supersede an older one.
    let mut stmt = ext.prepare("SELECT host,path,ts,available,total FROM disk_samples WHERE ts BETWEEN ?1 AND ?2 ORDER BY ts")?;
    let mut out = Disks::new();
    let mut rows = stmt.query([now - FRESH, now])?;
    while let Some(r) = rows.next()? {
        let raw: String = r.get(0)?;
        let host = usage::alias_host(ws, &raw);
        let mount: String = r.get(1)?;
        if !mount.starts_with('/') || mount.len() > 256 || mount.chars().any(char::is_control) {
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
        if self.observed.is_none_or(|t| reading.ts - t > FRESH) {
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
            self.free = None;
            self.candidate = None;
            return;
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
                .is_some_and(|t| now - t < i64::from(cfg.cooldown_secs) * 1000)
            {
                return;
            }
            self.last_alarm = Some(now);
        } else {
            self.reasons.clear();
            self.since = None;
        }
        self.alarm = low;
        self.pending = Some(now);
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
        if db::get_meta(conn, &key).and_then(|v| v.parse::<i64>().ok()) == Some(id) {
            self.pending = None;
            return None;
        }
        let free = self.free?;
        if now - self.observed? > FRESH
            || self.candidate != Some(self.alarm)
            || self.tried.is_some_and(|t| now - t < 300_000)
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
    now: i64,
) -> Saved {
    let cfg = &ws.config.alerts.storage;
    let mut mounts = coverage(ws, prev.mounts, &disks);
    for m in &mut mounts {
        if let Some(r) = disks.remove(&(m.host.clone(), m.mount.clone())) {
            let b = if ws.is_this_host(&m.host) {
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
        mounts,
    }
}

// GET also fills in configured mounts before the first collector pass.
fn coverage(ws: &Workspace, previous: Vec<Mount>, disks: &Disks) -> Vec<Mount> {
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
    wanted.extend(
        disks
            .keys()
            .chain(mounts.keys())
            .filter(|(h, _)| ws.is_this_host(h))
            .cloned(),
    );
    wanted
        .into_iter()
        .map(|key| {
            mounts.remove(&key).unwrap_or_else(|| Mount {
                host: key.0.clone(),
                mount: key.1.clone(),
                ..Default::default()
            })
        })
        .collect()
}

pub fn evaluate(ws: &Workspace, conn: &Connection) -> Result<()> {
    let cfg = &ws.config.alerts.storage;
    if !cfg.enabled {
        return Ok(());
    }
    let now = Utc::now().timestamp_millis();
    let due = |s: &Saved| s.updated.is_none_or(|t| !(0..15_000).contains(&(now - t)));
    if !due(&load(conn)?) {
        return Ok(());
    }
    let disks = samples(ws, now).unwrap_or_default();
    let metadata = btrfs(
        Path::new("/sys/fs/btrfs"),
        &fs::read_to_string("/proc/self/mountinfo").unwrap_or_default(),
    );
    let tx = conn.unchecked_transaction()?;
    let saved = load(&tx)?;
    if !due(&saved) {
        return Ok(());
    }
    let mut next = step(ws, saved, disks, metadata, now);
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
            key.clone(),
            None,
            move |result| {
                if result.is_some_and(|r| r.delivered > 0) {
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
        let cfg = StorageConfig::default();
        let conn = database();
        let mut m = Mount {
            host: "raptor".into(),
            mount: "/mnt/fast8t".into(),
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
        assert!(body.contains("raptor /mnt/fast8t: 598.00 GiB free (threshold 600 GiB)"));
        let saved = Saved {
            mounts: vec![m],
            updated: Some(200),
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
            "255 45 0:48 / /mnt/fast8t rw - btrfs /dev/nvme1n1p1 rw",
        );
        let b = disks["/mnt/fast8t"];
        assert_eq!(b.unallocated, 1048576);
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
host_aliases={{ local="raptor", oliver="maxq" }}
primary_disk_paths={{maxq="/data"}}
[[remote_hosts]]
host="maxq"
[[remote_hosts]]
host="moa"
[alerts.storage]
enabled=true
host_gib={{maxq=450}}
[alerts.storage.mount_gib.raptor]
"/mnt/fast8t"=620
"#,
                ext.display()
            ),
        )
        .unwrap();
        let ws = Workspace::discover(Some(tmp.path())).unwrap();
        let cfg = &ws.config.alerts.storage;
        assert_eq!(cfg.threshold("maxq", "/data"), 450 * GIB);
        assert_eq!(cfg.threshold("raptor", "/mnt/fast8t"), 620 * GIB);
        assert_eq!(cfg.threshold("moa", "/"), 400 * GIB);
        Connection::open(&ext).unwrap().execute_batch("CREATE TABLE disk_samples(ts INTEGER,host TEXT,path TEXT,available REAL,total REAL);
        INSERT INTO disk_samples VALUES(10,'oliver','/',42,62),(10,'oliver','/data',800,2000),
        (20,'oliver','/data',NULL,2000),(30,'local','/mnt/fast8t',619.999,7200),
        (31,'local','/mnt/fast8t',700,7200),(30,'local','/',400,3700);").unwrap();
        let saved = step(
            &ws,
            Saved::default(),
            samples(&ws, 30).unwrap(),
            Default::default(),
            30,
        );
        let conn = database();
        let cold = status(&ws, &conn).unwrap();
        assert!(cold["updated_at"].is_null());
        let expected = cold["mounts"].as_array().unwrap();
        assert_eq!(expected.len(), 3);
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
        assert_eq!(rows[1]["host"], "moa");
        assert_eq!(rows[1]["state"], "unknown");
        assert_eq!(rows[2]["state"], "healthy");
        assert_eq!(rows[3]["state"], "low");
    }
}
