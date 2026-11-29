use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_iso, ArtifactRecord};
use anyhow::{bail, Context, Result};
use chrono::Local;
use rusqlite::{params, Connection, OptionalExtension};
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
            path: None,
            kind: kind.to_string(),
            item_id,
            peer_id: peer_id.map(str::to_string),
            url: None,
            title: None,
            description: description.to_string(),
            author_summary: None,
            bullets: None,
            tags: None,
            size_bytes,
            created_at,
        },
        dest,
    ))
}

/// Strictly validate an external artifact URL: must start with `https://` or `http://` with a
/// non-empty host and contain zero control characters or whitespace (§9.3).
pub fn validate_external_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--url cannot be empty");
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        bail!("--url must not contain whitespace or control characters");
    }
    let lower = trimmed.to_ascii_lowercase();
    let rest = if let Some(r) = lower.strip_prefix("https://") {
        r
    } else if let Some(r) = lower.strip_prefix("http://") {
        r
    } else {
        bail!(
            "invalid --url '{}': must start strictly with https:// or http://",
            trimmed
        );
    };
    let host = rest.split('/').next().unwrap_or("");
    if host.is_empty() || host.starts_with('.') || host.contains('@') {
        bail!("invalid --url '{}': missing or malformed host", trimmed);
    }
    Ok(trimmed.to_string())
}

/// Register a first-class external link artifact (`peerswarm artifact link`, §9.3) with
/// author-provided title, summary, bullets, and tags (zero LLM calls).
#[allow(clippy::too_many_arguments)]
pub fn link_artifact(
    conn: &mut Connection,
    url: &str,
    title: &str,
    summary: &str,
    bullets_json: Option<&str>,
    tags_csv: Option<&str>,
    kind: &str,
    item_id: Option<i64>,
    peer_id: Option<&str>,
) -> Result<ArtifactRecord> {
    let valid_url = validate_external_url(url)?;
    let clean_title: String = title
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(120)
        .collect();
    if clean_title.is_empty() {
        bail!("--title cannot be empty");
    }
    let clean_summary: String = summary
        .chars()
        .filter(|c| !c.is_control() || *c == '\n')
        .collect::<String>()
        .trim()
        .chars()
        .take(500)
        .collect();
    if clean_summary.is_empty() {
        bail!("--summary cannot be empty");
    }

    let bullets: Option<Vec<String>> = if let Some(raw_b) = bullets_json.map(str::trim).filter(|s| !s.is_empty()) {
        let parsed: Vec<String> = serde_json::from_str(raw_b)
            .context("--bullets must be a valid JSON array of strings (e.g. '[\"Point 1\",\"Point 2\"]')")?;
        let cleaned: Vec<String> = parsed
            .into_iter()
            .map(|b| {
                b.chars()
                    .filter(|c| !c.is_control())
                    .collect::<String>()
                    .trim()
                    .chars()
                    .take(200)
                    .collect::<String>()
            })
            .filter(|b| !b.is_empty())
            .take(8)
            .collect();
        if cleaned.is_empty() {
            None
        } else {
            Some(cleaned)
        }
    } else {
        None
    };

    let tags: Option<Vec<String>> = if let Some(raw_t) = tags_csv.map(str::trim).filter(|s| !s.is_empty()) {
        let mut out = Vec::new();
        for tok in raw_t.split(',') {
            let t: String = tok
                .trim()
                .to_ascii_lowercase()
                .chars()
                .filter(|c| !c.is_control())
                .take(32)
                .collect();
            if !t.is_empty() && !out.contains(&t) {
                out.push(t);
                if out.len() >= 8 {
                    break;
                }
            }
        }
        if out.is_empty() {
            None
        } else {
            Some(out)
        }
    } else {
        None
    };

    let bullets_db = bullets.as_ref().and_then(|v| serde_json::to_string(v).ok());
    let tags_db = tags.as_ref().and_then(|v| serde_json::to_string(v).ok());
    let created_at = now_iso();
    let placeholder_path = format!("link:pending:{}", uuid::Uuid::new_v4());

    let tx = conn.transaction()?;
    tx.execute(
        "INSERT INTO artifacts (
            rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
            external_url, title, author_summary, author_bullets_json, author_tags_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            placeholder_path,
            kind,
            item_id,
            peer_id,
            clean_summary,
            created_at,
            valid_url,
            clean_title,
            clean_summary,
            bullets_db,
            tags_db,
        ],
    )?;
    let id = tx.last_insert_rowid();
    let rel_path = format!("link:{id}");
    tx.execute(
        "UPDATE artifacts SET rel_path = ?1 WHERE id = ?2",
        params![rel_path, id],
    )?;
    tx.commit()?;

    let safe_title = crate::sessions::redact_secrets_with_literals(&clean_title, &[]);
    log_event(
        conn,
        "artifact.link",
        peer_id.unwrap_or("operator"),
        &format!("Linked artifact #{} '{}' ({})", id, safe_title, valid_url),
        Some(&serde_json::json!({
            "artifact_id": id,
            "path": rel_path,
            "url": valid_url,
            "title": safe_title,
            "item_id": item_id,
        })),
    )?;

    Ok(ArtifactRecord {
        id,
        rel_path: rel_path.clone(),
        path: Some(rel_path),
        kind: kind.to_string(),
        item_id,
        peer_id: peer_id.map(str::to_string),
        url: Some(valid_url),
        title: Some(clean_title),
        description: clean_summary.clone(),
        author_summary: Some(clean_summary),
        bullets,
        tags,
        size_bytes: 0,
        created_at,
    })
}

pub fn get_artifact_by_rel_path(conn: &Connection, rel_path: &str) -> Result<Option<ArtifactRecord>> {
    conn.query_row(
        "SELECT id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
                external_url, title, author_summary, author_bullets_json, author_tags_json
         FROM artifacts WHERE rel_path = ?1",
        params![rel_path],
        map_artifact,
    )
    .optional()
    .map_err(Into::into)
}

pub fn list_artifacts(
    conn: &Connection,
    item_id: Option<i64>,
    limit: i64,
) -> Result<Vec<ArtifactRecord>> {
    let mut out = Vec::new();
    if let Some(iid) = item_id {
        let mut stmt = conn.prepare(
            "SELECT id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
                    external_url, title, author_summary, author_bullets_json, author_tags_json
             FROM artifacts WHERE item_id = ?1 ORDER BY id DESC LIMIT ?2",
        )?;
        for row in stmt.query_map(params![iid, limit], map_artifact)? {
            out.push(row?);
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
                    external_url, title, author_summary, author_bullets_json, author_tags_json
             FROM artifacts ORDER BY id DESC LIMIT ?1",
        )?;
        for row in stmt.query_map(params![limit], map_artifact)? {
            out.push(row?);
        }
    }
    Ok(out)
}

fn map_artifact(r: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRecord> {
    let rel_path: String = r.get(1)?;
    let url: Option<String> = r.get(8)?;
    let title: Option<String> = r.get(9)?;
    let author_summary: Option<String> = r.get(10)?;
    let bullets_raw: Option<String> = r.get(11)?;
    let tags_raw: Option<String> = r.get(12)?;
    let bullets: Option<Vec<String>> = bullets_raw
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let tags: Option<Vec<String>> = tags_raw
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let path = if url.is_some() {
        Some(rel_path.clone())
    } else {
        None
    };
    Ok(ArtifactRecord {
        id: r.get(0)?,
        rel_path,
        path,
        kind: r.get(2)?,
        item_id: r.get(3)?,
        peer_id: r.get(4)?,
        url,
        title,
        description: r.get(5)?,
        author_summary,
        bullets,
        tags,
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
