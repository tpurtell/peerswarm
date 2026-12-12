//! During #670 migration, every set pins its external evidence, even before promotion.
//! Mirror cache_gc_host_agent._sealed_set_references. Only a code change lifts the freeze.
use super::{PublicationRefs, RECORDED_FILE_MAX_BYTES};
use anyhow::{ensure, Context, Result};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::fs;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

fn hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

pub(super) fn collect(builds: &Path, refs: &mut PublicationRefs) -> Result<()> {
    let store = builds.join("placement-sets");
    let sets = store.join("sets");
    for dir in [builds, &store, &sets] {
        match dir.symlink_metadata() {
            Ok(meta) => ensure!(meta.is_dir(), "invalid directory {}", dir.display()),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                ensure!(
                    dir != sets || fs::read_dir(&store)?.next().is_none(),
                    "missing {}",
                    sets.display()
                );
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }
    }
    // A publisher can rename a pending directory while we open it. Re-enumerate
    // sealed names after the staging pass so the rename cannot hide its evidence.
    for pending in [true, false] {
        for entry in fs::read_dir(&sets)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            let name = name.to_str().context("invalid set name")?;
            if name.starts_with(".pending-") != pending {
                continue;
            }
            let meta = match path.symlink_metadata() {
                Err(e) if pending && e.kind() == ErrorKind::NotFound => continue,
                result => result?,
            };
            if meta.is_file()
                && name
                    .strip_prefix('.')
                    .and_then(|s| s.strip_suffix(".lock"))
                    .is_some_and(|key| hex(key, 32))
            {
                continue;
            }
            ensure!(
                meta.is_dir() && (pending || hex(name, 32)),
                "unexpected entry {}",
                path.display()
            );
            if let Err(err) = read_set(&path, name, pending, refs) {
                // Only an absent or still-being-written marker is inconclusive.
                // A parsed but unknown identity must keep all cache candidates.
                let incomplete = err
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::NotFound)
                    || err
                        .downcast_ref::<serde_json::Error>()
                        .is_some_and(|e| e.is_eof() || e.is_syntax());
                if !pending || !incomplete {
                    return Err(err).with_context(|| path.join("SET.json").display().to_string());
                }
                let age = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.elapsed().ok())
                    .map(|d| format!("{}s", d.as_secs()))
                    .unwrap_or_else(|| "unknown".into());
                eprintln!(
                    "warning: incomplete pending placement set {} age={age}: {err:#}",
                    path.display()
                );
            }
        }
    }
    Ok(())
}

fn read_set(path: &Path, name: &str, pending: bool, refs: &mut PublicationRefs) -> Result<()> {
    use std::os::fd::AsRawFd;
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(format!("/proc/self/fd/{}/SET.json", dir.as_raw_fd()))?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.len() <= RECORDED_FILE_MAX_BYTES,
        "invalid SET.json"
    );
    let mut raw = Vec::new();
    file.take(RECORDED_FILE_MAX_BYTES + 1)
        .read_to_end(&mut raw)?;
    ensure!(
        raw.len() as u64 <= RECORDED_FILE_MAX_BYTES,
        "oversized SET.json"
    );
    let Unique(data) = serde_json::from_slice(&raw)?;
    let key = data["set_xxh128"].as_str().context("missing set key")?;
    let rev = data["revision"].as_str().context("missing revision")?;
    ensure!(
        data["schema"].as_u64() == Some(1)
            && data["required_features"] == serde_json::json!([])
            && hex(key, 32)
            && (pending || key == name)
            && hex(rev, 40),
        "unknown set identity"
    );
    let pmul = data["pmul_aot_inputs"]
        .as_object()
        .context("missing PMUL identity")?;
    ensure!(
        pmul.is_empty()
            || (pmul.len() == 3
                && ["sm120", "sm121", "worker_union"]
                    .iter()
                    .all(|role| pmul.contains_key(*role))),
        "incomplete PMUL identity"
    );
    refs.revisions.insert(rev.to_owned());
    for (role, digest) in pmul {
        let sha = digest
            .as_str()
            .filter(|s| hex(s, 64))
            .context("bad PMUL digest")?;
        refs.shas
            .entry(sha.to_owned())
            .or_insert_with(|| format!("placement-sets/sets/{name} pmul_aot_inputs.{role}"));
    }
    Ok(())
}

// serde_json::Value alone silently overwrites duplicate keys. Reject ambiguity at every depth.
struct Unique(Value);
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Json;
        impl<'de> Visitor<'de> for Json {
            type Value = Unique;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("JSON with unique keys")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<Unique, M::Error> {
                let mut obj = serde_json::Map::new();
                while let Some((key, Unique(v))) = m.next_entry::<String, Unique>()? {
                    if obj.insert(key, v).is_some() {
                        return Err(de::Error::custom("duplicate key"));
                    }
                }
                Ok(Unique(Value::Object(obj)))
            }
            fn visit_seq<S: SeqAccess<'de>>(self, mut s: S) -> Result<Unique, S::Error> {
                let mut arr = vec![];
                while let Some(Unique(v)) = s.next_element()? {
                    arr.push(v);
                }
                Ok(Unique(Value::Array(arr)))
            }
            fn visit_unit<E>(self) -> Result<Unique, E> {
                Ok(Unique(Value::Null))
            }
            fn visit_str<E>(self, v: &str) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
        }
        d.deserialize_any(Json)
    }
}
