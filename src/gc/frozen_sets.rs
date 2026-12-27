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
    let obj = data.as_object().context("unknown set identity")?;
    let key = obj
        .get("set_xxh128")
        .and_then(Value::as_str)
        .context("missing set key")?;
    let rev = obj
        .get("revision")
        .and_then(Value::as_str)
        .context("missing revision")?;
    ensure!(
        obj.get("schema").and_then(Value::as_u64) == Some(1)
            && obj.get("required_features") == Some(&serde_json::json!([]))
            && hex(key, 32)
            && (pending || key == name)
            && hex(rev, 40),
        "unknown set identity"
    );
    // #1478 retired PMUL AOT inputs from new SET.json files: an absent key is valid,
    // while any present pmul_aot_inputs field is still strictly validated for pre-#1478 sets.
    let pmul_shas = if let Some(raw_pmul) = obj.get("pmul_aot_inputs") {
        let pmul = raw_pmul.as_object().context("invalid PMUL identity")?;
        ensure!(
            pmul.is_empty()
                || (pmul.len() == 3
                    && ["sm120", "sm121", "worker_union"]
                        .iter()
                        .all(|role| pmul.contains_key(*role))),
            "incomplete PMUL identity"
        );
        let mut shas = Vec::with_capacity(pmul.len());
        for (role, digest) in pmul {
            let sha = digest
                .as_str()
                .filter(|s| hex(s, 64))
                .context("bad PMUL digest")?;
            shas.push((role.as_str(), sha));
        }
        shas
    } else {
        Vec::new()
    };
    refs.revisions.insert(rev.to_owned());
    for (role, sha) in pmul_shas {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn write_set(builds: &Path, dir_name: &str, body: &Value) {
        let set_dir = builds.join("placement-sets/sets").join(dir_name);
        fs::create_dir_all(&set_dir).unwrap();
        fs::write(set_dir.join("SET.json"), body.to_string()).unwrap();
    }

    fn base_set(key: &str, rev: &str) -> serde_json::Map<String, Value> {
        let mut obj = serde_json::Map::new();
        obj.insert("schema".into(), json!(1));
        obj.insert("required_features".into(), json!([]));
        obj.insert("revision".into(), json!(rev));
        obj.insert("set_xxh128".into(), json!(key));
        obj
    }

    #[test]
    fn absent_pmul_aot_inputs_is_accepted_for_sealed_and_pending_sets() {
        let tmp = tempfile::tempdir().unwrap();
        let builds = tmp.path().join("builds");
        let sealed_key = "a".repeat(32);
        let sealed_rev = "1".repeat(40);
        let pending_key = "b".repeat(32);
        let pending_rev = "2".repeat(40);

        write_set(&builds, &sealed_key, &Value::Object(base_set(&sealed_key, &sealed_rev)));
        write_set(&builds, ".pending-1478", &Value::Object(base_set(&pending_key, &pending_rev)));

        let mut refs = PublicationRefs::default();
        collect(&builds, &mut refs).unwrap();
        assert!(refs.revisions.contains(&sealed_rev));
        assert!(refs.revisions.contains(&pending_rev));
        assert_eq!(refs.revisions.len(), 2);
        assert!(refs.shas.is_empty());
    }

    #[test]
    fn empty_pmul_aot_inputs_object_is_accepted() {
        let tmp = tempfile::tempdir().unwrap();
        let builds = tmp.path().join("builds");
        let key = "a".repeat(32);
        let rev = "3".repeat(40);
        let mut set = base_set(&key, &rev);
        set.insert("pmul_aot_inputs".into(), json!({}));
        write_set(&builds, &key, &Value::Object(set));

        let mut refs = PublicationRefs::default();
        collect(&builds, &mut refs).unwrap();
        assert!(refs.revisions.contains(&rev));
        assert_eq!(refs.revisions.len(), 1);
        assert!(refs.shas.is_empty());
    }

    #[test]
    fn valid_three_role_pmul_aot_inputs_records_all_shas() {
        let tmp = tempfile::tempdir().unwrap();
        let builds = tmp.path().join("builds");
        let key = "a".repeat(32);
        let rev = "4".repeat(40);
        let sha120 = "b".repeat(64);
        let sha121 = "c".repeat(64);
        let sha_worker = "d".repeat(64);
        let mut set = base_set(&key, &rev);
        set.insert(
            "pmul_aot_inputs".into(),
            json!({
                "sm120": sha120,
                "sm121": sha121,
                "worker_union": sha_worker,
            }),
        );
        write_set(&builds, &key, &Value::Object(set));

        let mut refs = PublicationRefs::default();
        collect(&builds, &mut refs).unwrap();
        assert!(refs.revisions.contains(&rev));
        assert_eq!(refs.shas.len(), 3);
        assert_eq!(
            refs.shas.get(&sha120).map(String::as_str),
            Some(format!("placement-sets/sets/{key} pmul_aot_inputs.sm120").as_str())
        );
        assert_eq!(
            refs.shas.get(&sha121).map(String::as_str),
            Some(format!("placement-sets/sets/{key} pmul_aot_inputs.sm121").as_str())
        );
        assert_eq!(
            refs.shas.get(&sha_worker).map(String::as_str),
            Some(format!("placement-sets/sets/{key} pmul_aot_inputs.worker_union").as_str())
        );
    }

    #[test]
    fn malformed_pmul_aot_inputs_is_rejected_for_sealed_and_pending_sets() {
        let key = "a".repeat(32);
        let rev = "5".repeat(40);
        let good1 = "1".repeat(64);
        let good2 = "2".repeat(64);
        let good3 = "3".repeat(64);

        let bad_cases: Vec<(&str, Value)> = vec![
            ("null", json!(null)),
            ("array", json!([])),
            ("string", json!("x")),
            ("integer", json!(42)),
            ("boolean", json!(true)),
            ("one role", json!({"sm120": good1})),
            ("two roles", json!({"sm120": good1, "sm121": good2})),
            (
                "wrong role name",
                json!({"sm120": good1, "sm121": good2, "other": good3}),
            ),
            (
                "extra role",
                json!({"sm120": good1, "sm121": good2, "worker_union": good3, "extra": "4".repeat(64)}),
            ),
            (
                "short digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": "abc"}),
            ),
            (
                "63-char digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": "a".repeat(63)}),
            ),
            (
                "65-char digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": "a".repeat(65)}),
            ),
            (
                "uppercase digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": "A".repeat(64)}),
            ),
            (
                "non-hex digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": "g".repeat(64)}),
            ),
            (
                "non-string digest",
                json!({"sm120": good1, "sm121": good2, "worker_union": null}),
            ),
        ];

        for dir_name in [key.as_str(), ".pending-bad"] {
            for (label, bad_pmul) in &bad_cases {
                let tmp = tempfile::tempdir().unwrap();
                let builds = tmp.path().join("builds");
                let mut set = base_set(&key, &rev);
                set.insert("pmul_aot_inputs".into(), bad_pmul.clone());
                write_set(&builds, dir_name, &Value::Object(set));

                let mut refs = PublicationRefs::default();
                let err = collect(&builds, &mut refs)
                    .expect_err(&format!("{dir_name}: expected error for {label}"));
                assert!(
                    err.to_string().contains("SET.json"),
                    "{dir_name}/{label}: unexpected error {err:#}"
                );
                assert!(
                    refs.revisions.is_empty() && refs.shas.is_empty(),
                    "{dir_name}/{label}: refs mutated on error: {refs:?}"
                );
            }
        }
    }
}
