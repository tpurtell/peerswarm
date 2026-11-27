use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_iso, ArtifactRecord};
use anyhow::{bail, Context, Result};
use chrono::Local;
use rusqlite::{params, Connection};
use std::io::Read;
use std::path::{Path, PathBuf};

pub fn today_dir(ws: &Workspace) -> Result<PathBuf> {
    let now = Local::now();
    let dir = ws
        .data_dir
        .join(now.format("%Y").to_string())
        .join(now.format("%m").to_string())
        .join(now.format("%d").to_string());
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("failed creating artifact dir {}", dir.display()))?;
    Ok(dir)
}

pub fn allocate_path(ws: &Workspace, name: &str) -> Result<(PathBuf, String)> {
    let clean = sanitize_filename(name)?;
    let dir = today_dir(ws)?;
    let full = dir.join(&clean);
    let rel = full
        .strip_prefix(&ws.work_dir)
        .unwrap_or(&full)
        .display()
        .to_string();
    Ok((full, rel))
}

pub fn put_artifact(
    ws: &Workspace,
    conn: &Connection,
    name: &str,
    from_file: Option<&Path>,
    content: Option<&str>,
    kind: &str,
    item_id: Option<i64>,
    peer_id: Option<&str>,
    description: &str,
) -> Result<(ArtifactRecord, PathBuf)> {
    let (dest, rel_path) = allocate_path(ws, name)?;
    let bytes: Vec<u8> = if let Some(src) = from_file {
        std::fs::read(src).with_context(|| format!("failed reading {}", src.display()))?
    } else if let Some(text) = content {
        text.as_bytes().to_vec()
    } else {
        let mut buf = Vec::new();
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("failed reading artifact content from stdin")?;
        buf
    };
    std::fs::write(&dest, &bytes)
        .with_context(|| format!("failed writing artifact {}", dest.display()))?;

    let size_bytes = bytes.len() as i64;
    let created_at = now_iso();
    conn.execute(
        "INSERT INTO artifacts (rel_path, kind, item_id, peer_id, description, size_bytes, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(rel_path) DO UPDATE SET
           kind = excluded.kind,
           item_id = COALESCE(excluded.item_id, artifacts.item_id),
           peer_id = COALESCE(excluded.peer_id, artifacts.peer_id),
           description = CASE WHEN excluded.description != '' THEN excluded.description ELSE artifacts.description END,
           size_bytes = excluded.size_bytes,
           created_at = excluded.created_at",
        params![rel_path, kind, item_id, peer_id, description, size_bytes, created_at],
    )?;
    let id: i64 = conn.query_row(
        "SELECT id FROM artifacts WHERE rel_path = ?1",
        params![rel_path],
        |r| r.get(0),
    )?;
    log_event(
        conn,
        "artifact.put",
        peer_id.unwrap_or("operator"),
        &format!("Stored artifact {} ({} bytes)", rel_path, size_bytes),
        None,
    )?;
    Ok((
        ArtifactRecord {
            id,
            rel_path,
            kind: kind.to_string(),
            item_id,
            peer_id: peer_id.map(str::to_string),
            description: description.to_string(),
            size_bytes,
            created_at,
        },
        dest,
    ))
}

pub fn list_artifacts(
    conn: &Connection,
    item_id: Option<i64>,
    limit: i64,
) -> Result<Vec<ArtifactRecord>> {
    let mut out = Vec::new();
    if let Some(iid) = item_id {
        let mut stmt = conn.prepare(
            "SELECT id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at
             FROM artifacts WHERE item_id = ?1 ORDER BY id DESC LIMIT ?2",
        )?;
        for row in stmt.query_map(params![iid, limit], map_artifact)? {
            out.push(row?);
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at
             FROM artifacts ORDER BY id DESC LIMIT ?1",
        )?;
        for row in stmt.query_map(params![limit], map_artifact)? {
            out.push(row?);
        }
    }
    Ok(out)
}

fn map_artifact(r: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRecord> {
    Ok(ArtifactRecord {
        id: r.get(0)?,
        rel_path: r.get(1)?,
        kind: r.get(2)?,
        item_id: r.get(3)?,
        peer_id: r.get(4)?,
        description: r.get(5)?,
        size_bytes: r.get(6)?,
        created_at: r.get(7)?,
    })
}

fn sanitize_filename(name: &str) -> Result<String> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.starts_with('.')
    {
        bail!("invalid artifact filename '{}'", name);
    }
    Ok(trimmed.to_string())
}
