use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_iso, ArtifactRecord, ChatAttachmentView};
use anyhow::{bail, Context, Result};
use chrono::Local;
use image::codecs::jpeg::JpegEncoder;
use image::codecs::png::PngEncoder;
use image::imageops::FilterType;
use image::{ImageEncoder, ImageFormat, ImageReader, Limits};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashSet;
use std::io::{Cursor, Read, Write};
use std::path::{Path, PathBuf};

pub const MAX_ATTACHMENT_UPLOAD_BYTES: usize = 25 * 1024 * 1024; // 25 MiB hard streaming cap (§9.7)
pub const MAX_CHAT_ATTACHMENTS: usize = 4;
const MAX_IMAGE_DECODE_DIM: u32 = 16_384;
const MAX_IMAGE_DECODE_ALLOC_BYTES: u64 = 128 * 1024 * 1024;
const MAX_IMAGE_STORED_DIM: u32 = 4096;

const ARTIFACT_SELECT_COLS: &str = "id, rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
                external_url, title, author_summary, author_bullets_json, author_tags_json,
                category, original_name, mime, width, height, bytes, sha256";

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
            category: None,
            original_name: None,
            mime: None,
            width: None,
            height: None,
            bytes: None,
            sha256: None,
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
    literals: &[String],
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

    // The event can be summarized, so remove secrets (`literals` are the known ones) from its copy of the title before
    // it's cut (item #160). Do it before and after control characters are removed, because a secret can have one, and
    // removing them can join one. The saved title doesn't change.
    let scrub = |s: &str| crate::sessions::redact_secrets_with_literals(s, literals);
    let event_title: String = scrub(title).chars().filter(|c| !c.is_control()).collect();
    let safe_title: String = scrub(event_title.trim()).chars().take(120).collect();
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
        category: None,
        original_name: None,
        mime: None,
        width: None,
        height: None,
        bytes: None,
        sha256: None,
        size_bytes: 0,
        created_at,
    })
}

pub fn get_artifact_by_rel_path(conn: &Connection, rel_path: &str) -> Result<Option<ArtifactRecord>> {
    let sql = format!("SELECT {ARTIFACT_SELECT_COLS} FROM artifacts WHERE rel_path = ?1");
    conn.query_row(&sql, params![rel_path], map_artifact)
        .optional()
        .map_err(Into::into)
}

pub fn get_artifact_by_id(conn: &Connection, id: i64) -> Result<Option<ArtifactRecord>> {
    let sql = format!("SELECT {ARTIFACT_SELECT_COLS} FROM artifacts WHERE id = ?1");
    conn.query_row(&sql, params![id], map_artifact)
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
        let sql = format!(
            "SELECT {ARTIFACT_SELECT_COLS} FROM artifacts WHERE item_id = ?1 ORDER BY id DESC LIMIT ?2"
        );
        let mut stmt = conn.prepare(&sql)?;
        for row in stmt.query_map(params![iid, limit], map_artifact)? {
            out.push(row?);
        }
    } else {
        let sql = format!(
            "SELECT {ARTIFACT_SELECT_COLS} FROM artifacts ORDER BY id DESC LIMIT ?1"
        );
        let mut stmt = conn.prepare(&sql)?;
        for row in stmt.query_map(params![limit], map_artifact)? {
            out.push(row?);
        }
    }
    Ok(out)
}

/// Fetch artifacts matching an explicit set of `rel_path`s (chunked below SQLite's bind-parameter
/// limit), avoiding truncation behind a workspace-wide `LIMIT`.
pub fn list_artifacts_by_rel_paths(
    conn: &Connection,
    rel_paths: &HashSet<String>,
) -> Result<Vec<ArtifactRecord>> {
    if rel_paths.is_empty() {
        return Ok(Vec::new());
    }
    let paths: Vec<&str> = rel_paths.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    for chunk in paths.chunks(400) {
        let mut placeholders = String::with_capacity(chunk.len() * 4);
        for i in 0..chunk.len() {
            if i > 0 {
                placeholders.push(',');
            }
            placeholders.push('?');
            placeholders.push_str(&(i + 1).to_string());
        }
        let sql = format!(
            "SELECT {ARTIFACT_SELECT_COLS} FROM artifacts WHERE rel_path IN ({placeholders}) ORDER BY id DESC"
        );
        let mut stmt = conn.prepare(&sql)?;
        let vals: Vec<rusqlite::types::Value> = chunk
            .iter()
            .map(|p| rusqlite::types::Value::Text((*p).to_string()))
            .collect();
        for row in stmt.query_map(rusqlite::params_from_iter(vals), map_artifact)? {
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
    let category: Option<String> = r.get(13)?;
    let original_name: Option<String> = r.get(14)?;
    let mime: Option<String> = r.get(15)?;
    let width: Option<u32> = r.get::<_, Option<i64>>(16)?.and_then(|v| u32::try_from(v).ok());
    let height: Option<u32> = r.get::<_, Option<i64>>(17)?.and_then(|v| u32::try_from(v).ok());
    let bytes: Option<u64> = r.get::<_, Option<i64>>(18)?.and_then(|v| u64::try_from(v).ok());
    let sha256: Option<String> = r.get(19)?;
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
        category,
        original_name,
        mime,
        width,
        height,
        bytes,
        sha256,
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

// ============================================================================
// §9.7 Operator Chat Screenshot & Safe File Attachments (`chat.attachments`)
// ============================================================================

#[derive(Debug, Clone)]
pub struct UploadError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl UploadError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub fn to_json_string(&self) -> String {
        serde_json::json!({
            "error": self.message,
            "code": self.code,
        })
        .to_string()
    }
}

const ALLOWED_TEXT_EXTS: &[&str] = &[
    "txt", "md", "log", "json", "jsonl", "csv", "tsv", "yaml", "yml", "toml", "diff", "patch",
    "py", "rs", "sh", "js", "ts", "jsx", "tsx", "html", "htm", "css", "xml", "sql", "c", "h",
    "cpp", "cu", "cuh", "proto", "ini", "cfg", "conf",
];

fn percent_decode_utf8(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let h1 = (bytes[i + 1] as char).to_digit(16);
            let h2 = (bytes[i + 2] as char).to_digit(16);
            if let (Some(a), Some(b)) = (h1, h2) {
                out.push(((a << 4) | b) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Sanitize an optional client-supplied `X-Filename` header: strips directory components,
/// control characters, NULs, quotes, semicolons, backslashes, and leading dots; clamps to <= 128 chars.
pub fn sanitize_upload_filename(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    let decoded = percent_decode_utf8(raw);
    let base = decoded
        .rsplit(['/', '\\'])
        .find(|seg| !seg.trim().is_empty())
        .unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|&c| {
            !c.is_control()
                && c != '\0'
                && c != '"'
                && c != '\''
                && c != ';'
                && c != '/'
                && c != '\\'
        })
        .collect::<String>()
        .trim()
        .trim_start_matches('.')
        .trim()
        .chars()
        .take(128)
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        None
    } else {
        Some(cleaned)
    }
}

fn strip_known_ext(name: &str) -> &str {
    let low = name.to_ascii_lowercase();
    if low.ends_with(".tar.gz") && name.len() > ".tar.gz".len() {
        return &name[..name.len() - ".tar.gz".len()];
    }
    if let Some((stem, ext)) = name.rsplit_once('.') {
        if !stem.is_empty() && !ext.is_empty() {
            return stem;
        }
    }
    name
}

fn replace_or_append_ext(name: &str, new_ext: &str) -> String {
    let stem = strip_known_ext(name).trim_end_matches('.');
    let suffix = format!(".{new_ext}");
    let max_stem_chars = 128usize.saturating_sub(suffix.chars().count()).max(1);
    let truncated_stem: String = stem.chars().take(max_stem_chars).collect();
    if truncated_stem.is_empty() {
        format!("attachment{suffix}")
    } else {
        format!("{truncated_stem}{suffix}")
    }
}

/// Normalize the displayed/stored filename so its extension matches the validated stored
/// category and MIME type (e.g., `photo.webp` re-encoded to JPEG becomes `photo.jpg`;
/// `anim.gif` re-encoded to PNG becomes `anim.png`; extensionless names receive `.safe_ext`).
pub fn normalize_attachment_filename(
    clean_name: Option<String>,
    category: &str,
    safe_ext: &str,
    sha256: &str,
) -> String {
    let Some(name) = clean_name else {
        let prefix: String = sha256.chars().take(12).collect();
        return format!("{prefix}.{safe_ext}");
    };
    let ext = extract_lower_extension(&name);
    match category {
        "image" => {
            let compatible = match safe_ext {
                "png" => ext.as_deref() == Some("png"),
                "jpg" => matches!(ext.as_deref(), Some("jpg" | "jpeg")),
                _ => ext.as_deref() == Some(safe_ext),
            };
            if compatible {
                name
            } else {
                replace_or_append_ext(&name, safe_ext)
            }
        }
        "pdf" => {
            if ext.as_deref() == Some("pdf") {
                name
            } else {
                replace_or_append_ext(&name, "pdf")
            }
        }
        "archive" => {
            let compatible = match safe_ext {
                "zip" => ext.as_deref() == Some("zip"),
                "tar.gz" => matches!(ext.as_deref(), Some("tar.gz" | "tgz")),
                "gz" => ext.as_deref() == Some("gz"),
                _ => ext.as_deref() == Some(safe_ext),
            };
            if compatible {
                name
            } else {
                replace_or_append_ext(&name, safe_ext)
            }
        }
        "text" => {
            if ext.is_some() {
                name
            } else {
                replace_or_append_ext(&name, safe_ext)
            }
        }
        _ => name,
    }
}

/// Strictly ASCII-safe filename for `Content-Disposition` headers, with extension normalized
/// to match the validated served category/MIME type.
pub fn ascii_safe_disposition_filename(name: &str, category: &str, fallback_ext: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('.')
        .chars()
        .take(96)
        .collect();
    if cleaned.is_empty() {
        return format!("attachment.{fallback_ext}");
    }
    normalize_attachment_filename(Some(cleaned), category, fallback_ext, "attachment00")
}

fn extract_lower_extension(filename: &str) -> Option<String> {
    let low = filename.to_ascii_lowercase();
    if low.ends_with(".tar.gz") && low.len() > ".tar.gz".len() {
        return Some("tar.gz".to_string());
    }
    let (stem, ext) = low.rsplit_once('.')?;
    if stem.is_empty() || ext.is_empty() {
        return None;
    }
    Some(ext.to_string())
}

fn atomic_write_bytes(dest: &Path, data: &[u8]) -> Result<()> {
    if dest.exists() {
        return Ok(());
    }
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = dest.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    {
        let mut f = std::fs::File::create(&tmp)
            .with_context(|| format!("failed creating temp upload {}", tmp.display()))?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dest).with_context(|| {
        let _ = std::fs::remove_file(&tmp);
        format!("failed moving {} -> {}", tmp.display(), dest.display())
    })?;
    Ok(())
}

fn encode_sanitized_image(
    img: &image::DynamicImage,
    prefer_png: bool,
) -> std::result::Result<(Vec<u8>, &'static str, &'static str), UploadError> {
    let w = img.width();
    let h = img.height();
    let mut out = Vec::new();
    if prefer_png || img.color().has_alpha() {
        let enc = PngEncoder::new(&mut out);
        if img.color().has_alpha() {
            let rgba = img.to_rgba8();
            enc.write_image(&rgba, w, h, image::ExtendedColorType::Rgba8)
                .map_err(|e| {
                    UploadError::new(400, "invalid_image", format!("failed encoding PNG: {e}"))
                })?;
        } else {
            let rgb = img.to_rgb8();
            enc.write_image(&rgb, w, h, image::ExtendedColorType::Rgb8)
                .map_err(|e| {
                    UploadError::new(400, "invalid_image", format!("failed encoding PNG: {e}"))
                })?;
        }
        Ok((out, "image/png", "png"))
    } else {
        let rgb = img.to_rgb8();
        let mut enc = JpegEncoder::new_with_quality(&mut out, 88);
        enc.encode(&rgb, w, h, image::ExtendedColorType::Rgb8)
            .map_err(|e| {
                UploadError::new(400, "invalid_image", format!("failed encoding JPEG: {e}"))
            })?;
        Ok((out, "image/jpeg", "jpg"))
    }
}

fn strict_image_limits() -> Limits {
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_DECODE_DIM);
    limits.max_image_height = Some(MAX_IMAGE_DECODE_DIM);
    limits.max_alloc = Some(MAX_IMAGE_DECODE_ALLOC_BYTES);
    limits
}

/// Validate, sanitize (re-encoding images to strip 100% metadata and downscale >4096px),
/// content-address, store atomically under `work/data/YYYY/MM/DD/operator-uploads/`, and index
/// an operator chat attachment in SQLite (`§9.7`).
pub fn upload_operator_attachment(
    ws: &Workspace,
    conn: &Connection,
    raw_bytes: &[u8],
    content_type_hdr: &str,
    filename_hdr: Option<&str>,
) -> std::result::Result<ChatAttachmentView, UploadError> {
    if raw_bytes.is_empty() {
        return Err(UploadError::new(400, "empty_body", "upload body is empty"));
    }
    if raw_bytes.len() > MAX_ATTACHMENT_UPLOAD_BYTES {
        return Err(UploadError::new(
            413,
            "payload_too_large",
            "attachment exceeds 25 MiB limit",
        ));
    }

    let ct_base = content_type_hdr
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let clean_name = sanitize_upload_filename(filename_hdr);
    let ext_opt = clean_name.as_deref().and_then(extract_lower_extension);
    let ct_generic = ct_base.is_empty() || ct_base == "application/octet-stream";

    // Explicitly block SVG and raw HEIC/HEIF regardless of extension/MIME combination.
    if ct_base == "image/svg+xml"
        || ct_base == "image/heic"
        || ct_base == "image/heif"
        || matches!(ext_opt.as_deref(), Some("svg" | "heic" | "heif"))
    {
        return Err(UploadError::new(
            415,
            "unsupported_media_type",
            format!(
                "unsupported media type '{}'",
                if ct_base.is_empty() {
                    ext_opt.as_deref().unwrap_or("unknown")
                } else {
                    ct_base.as_str()
                }
            ),
        ));
    }

    enum UploadPlan {
        Image(ImageFormat, bool), // (format, prefer_png)
        Text(String),             // safe_ext
        Pdf,
        ArchiveZip,
        ArchiveGzip(String),      // "tar.gz" or "gz"
    }

    let check_ext_compat = |allowed: &[&str], label: &str| -> std::result::Result<(), UploadError> {
        if let Some(ref ext) = ext_opt {
            if !allowed.contains(&ext.as_str()) {
                return Err(UploadError::new(
                    415,
                    "unsupported_media_type",
                    format!("file extension '.{ext}' is incompatible with {label}"),
                ));
            }
        }
        Ok(())
    };

    const ALLOWED_IMAGE_EXTS: &[&str] = &["png", "jpg", "jpeg", "webp", "gif"];
    const ALLOWED_PDF_EXTS: &[&str] = &["pdf"];
    const ALLOWED_ZIP_EXTS: &[&str] = &["zip"];
    const ALLOWED_GZIP_EXTS: &[&str] = &["tar.gz", "tgz", "gz"];

    let plan = match ct_base.as_str() {
        "image/png" => {
            check_ext_compat(ALLOWED_IMAGE_EXTS, "image/png")?;
            UploadPlan::Image(ImageFormat::Png, true)
        }
        "image/jpeg" => {
            check_ext_compat(ALLOWED_IMAGE_EXTS, "image/jpeg")?;
            UploadPlan::Image(ImageFormat::Jpeg, false)
        }
        "image/webp" => {
            check_ext_compat(ALLOWED_IMAGE_EXTS, "image/webp")?;
            UploadPlan::Image(ImageFormat::WebP, false)
        }
        "image/gif" => {
            check_ext_compat(ALLOWED_IMAGE_EXTS, "image/gif")?;
            UploadPlan::Image(ImageFormat::Gif, true)
        }
        "application/pdf" => {
            check_ext_compat(ALLOWED_PDF_EXTS, "application/pdf")?;
            UploadPlan::Pdf
        }
        "application/zip" | "application/x-zip-compressed" => {
            check_ext_compat(ALLOWED_ZIP_EXTS, "application/zip")?;
            UploadPlan::ArchiveZip
        }
        "application/gzip" | "application/x-gzip" => {
            check_ext_compat(ALLOWED_GZIP_EXTS, "application/gzip")?;
            let safe_ext = match ext_opt.as_deref() {
                Some("tar.gz" | "tgz") => "tar.gz".to_string(),
                _ => "gz".to_string(),
            };
            UploadPlan::ArchiveGzip(safe_ext)
        }
        _ if ct_base.starts_with("text/")
            || matches!(
                ct_base.as_str(),
                "application/json"
                    | "application/toml"
                    | "application/yaml"
                    | "application/x-yaml"
                    | "application/xml"
                    | "application/javascript"
                    | "application/x-javascript"
                    | "application/x-sh"
            ) =>
        {
            // Never allow disallowed extensions (e.g. .exe, .dll) even when paired with text/plain!
            if let Some(ref ext) = ext_opt {
                if !ALLOWED_TEXT_EXTS.contains(&ext.as_str()) {
                    return Err(UploadError::new(
                        415,
                        "unsupported_media_type",
                        format!("disallowed file extension '.{ext}'"),
                    ));
                }
                UploadPlan::Text(ext.clone())
            } else {
                let default_ext = match ct_base.as_str() {
                    "application/json" => "json",
                    "application/toml" => "toml",
                    "application/yaml" | "application/x-yaml" => "yaml",
                    "text/markdown" => "md",
                    "text/csv" => "csv",
                    _ => "txt",
                };
                UploadPlan::Text(default_ext.to_string())
            }
        }
        _ if ct_generic => match ext_opt.as_deref() {
            Some("png") => UploadPlan::Image(ImageFormat::Png, true),
            Some("jpg" | "jpeg") => UploadPlan::Image(ImageFormat::Jpeg, false),
            Some("webp") => UploadPlan::Image(ImageFormat::WebP, false),
            Some("gif") => UploadPlan::Image(ImageFormat::Gif, true),
            Some("pdf") => UploadPlan::Pdf,
            Some("zip") => UploadPlan::ArchiveZip,
            Some("tar.gz" | "tgz") => UploadPlan::ArchiveGzip("tar.gz".to_string()),
            Some("gz") => UploadPlan::ArchiveGzip("gz".to_string()),
            Some(ext) if ALLOWED_TEXT_EXTS.contains(&ext) => UploadPlan::Text(ext.to_string()),
            _ => {
                return Err(UploadError::new(
                    415,
                    "unsupported_media_type",
                    "unsupported media type or file extension",
                ));
            }
        },
        _ => {
            return Err(UploadError::new(
                415,
                "unsupported_media_type",
                format!("unsupported Content-Type '{ct_base}'"),
            ));
        }
    };

    let (category, kind, stored_bytes, served_mime, safe_ext, width, height): (
        &'static str,
        &'static str,
        Vec<u8>,
        &'static str,
        String,
        Option<u32>,
        Option<u32>,
    ) = match plan {
        UploadPlan::Image(fmt, prefer_png) => {
            let mut reader = ImageReader::with_format(Cursor::new(raw_bytes), fmt);
            reader.limits(strict_image_limits());
            let mut img = reader.decode().map_err(|e| {
                UploadError::new(400, "invalid_image", format!("failed decoding image: {e}"))
            })?;
            if img.width() == 0 || img.height() == 0 {
                return Err(UploadError::new(
                    400,
                    "invalid_image",
                    "image dimensions must be non-zero",
                ));
            }
            if img.width() > MAX_IMAGE_STORED_DIM || img.height() > MAX_IMAGE_STORED_DIM {
                img = img.resize(MAX_IMAGE_STORED_DIM, MAX_IMAGE_STORED_DIM, FilterType::Triangle);
            }
            let (encoded, mime, ext) = encode_sanitized_image(&img, prefer_png)?;
            (
                "image",
                "image",
                encoded,
                mime,
                ext.to_string(),
                Some(img.width()),
                Some(img.height()),
            )
        }
        UploadPlan::Text(ext) => {
            if raw_bytes.contains(&0) {
                return Err(UploadError::new(
                    400,
                    "invalid_file",
                    "text attachment contains NUL bytes (binary content rejected)",
                ));
            }
            if std::str::from_utf8(raw_bytes).is_err() {
                return Err(UploadError::new(
                    400,
                    "invalid_file",
                    "text attachment is not valid UTF-8",
                ));
            }
            (
                "text",
                "file",
                raw_bytes.to_vec(),
                "text/plain; charset=utf-8",
                ext,
                None,
                None,
            )
        }
        UploadPlan::Pdf => {
            if !raw_bytes.starts_with(b"%PDF-") {
                return Err(UploadError::new(
                    400,
                    "invalid_file",
                    "PDF attachment missing %PDF- header",
                ));
            }
            (
                "pdf",
                "file",
                raw_bytes.to_vec(),
                "application/pdf",
                "pdf".to_string(),
                None,
                None,
            )
        }
        UploadPlan::ArchiveZip => {
            if !(raw_bytes.starts_with(b"PK\x03\x04") || raw_bytes.starts_with(b"PK\x05\x06")) {
                return Err(UploadError::new(
                    400,
                    "invalid_file",
                    "ZIP attachment missing valid PK magic header",
                ));
            }
            (
                "archive",
                "file",
                raw_bytes.to_vec(),
                "application/octet-stream",
                "zip".to_string(),
                None,
                None,
            )
        }
        UploadPlan::ArchiveGzip(ext) => {
            if !(raw_bytes.len() >= 2 && raw_bytes[0] == 0x1f && raw_bytes[1] == 0x8b) {
                return Err(UploadError::new(
                    400,
                    "invalid_file",
                    "gzip attachment missing valid 0x1f 0x8b magic header",
                ));
            }
            (
                "archive",
                "file",
                raw_bytes.to_vec(),
                "application/octet-stream",
                ext,
                None,
                None,
            )
        }
    };

    let sha256 = crate::auth::sha256_hex(&stored_bytes);
    let display_name = normalize_attachment_filename(clean_name, category, &safe_ext, &sha256);
    let stored_len = stored_bytes.len() as u64;

    let upload_dir = today_dir(ws)
        .map_err(|e| UploadError::new(500, "storage_error", e.to_string()))?
        .join("operator-uploads");
    std::fs::create_dir_all(&upload_dir)
        .map_err(|e| UploadError::new(500, "storage_error", e.to_string()))?;
    let full_path = upload_dir.join(format!("{sha256}.{safe_ext}"));
    atomic_write_bytes(&full_path, &stored_bytes)
        .map_err(|e| UploadError::new(500, "storage_error", e.to_string()))?;

    let rel_path = full_path
        .strip_prefix(&ws.work_dir)
        .unwrap_or(&full_path)
        .display()
        .to_string();
    let desc = if let (Some(w), Some(h)) = (width, height) {
        format!("Operator screenshot ({w}x{h}, {served_mime}): {display_name}")
    } else {
        format!("Operator file ({category}, {served_mime}): {display_name}")
    };
    let created_at = now_iso();

    // Register content-addressed file once in `artifacts` (immutable first-write; never overwrite
    // existing metadata on content dedup so artifact summaries remain stable).
    conn.execute(
        "INSERT OR IGNORE INTO artifacts (
            rel_path, kind, item_id, peer_id, description, size_bytes, created_at,
            category, original_name, mime, width, height, bytes, sha256
         ) VALUES (?1, ?2, NULL, 'operator', ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            rel_path,
            kind,
            desc,
            stored_len as i64,
            created_at,
            category,
            display_name,
            served_mime,
            width.map(|v| v as i64),
            height.map(|v| v as i64),
            stored_len as i64,
            sha256,
        ],
    )
    .map_err(|e| UploadError::new(500, "db_error", e.to_string()))?;

    // Always insert a fresh immutable logical attachment row in `chat_attachments` so
    // uploading identical bytes under two different filenames produces two distinct immutable
    // attachment IDs whose names never overwrite each other (Review #85 I1).
    conn.execute(
        "INSERT INTO chat_attachments (
            rel_path, category, original_name, mime, width, height, bytes, sha256, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            rel_path,
            category,
            display_name,
            served_mime,
            width.map(|v| v as i64),
            height.map(|v| v as i64),
            stored_len as i64,
            sha256,
            created_at,
        ],
    )
    .map_err(|e| UploadError::new(500, "db_error", e.to_string()))?;

    let id = conn.last_insert_rowid();

    let _ = log_event(
        conn,
        "operator.attachment",
        "operator",
        &format!("Uploaded {category} attachment #{id} ({display_name}, {stored_len} bytes)"),
        Some(&serde_json::json!({
            "attachment_id": id,
            "category": category,
            "mime": served_mime,
            "bytes": stored_len,
            "width": width,
            "height": height,
        })),
    );

    Ok(ChatAttachmentView {
        id,
        category: category.to_string(),
        name: display_name,
        mime: served_mime.to_string(),
        bytes: stored_len,
        width,
        height,
        path: rel_path,
        url: format!("/api/operator/attachments/{id}"),
        thumb_url: if category == "image" {
            Some(format!("/api/operator/attachments/{id}?w=320"))
        } else {
            None
        },
        sha256,
    })
}

pub fn attachment_view_from_artifact(art: &ArtifactRecord) -> Option<ChatAttachmentView> {
    let category = art.category.as_deref()?;
    if !matches!(category, "image" | "text" | "pdf" | "archive") {
        return None;
    }
    let name = art
        .original_name
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            Path::new(&art.rel_path)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("attachment")
                .to_string()
        });
    let mime = art
        .mime
        .clone()
        .unwrap_or_else(|| match category {
            "image" => "image/png".to_string(),
            "text" => "text/plain; charset=utf-8".to_string(),
            "pdf" => "application/pdf".to_string(),
            _ => "application/octet-stream".to_string(),
        });
    let bytes = art.bytes.unwrap_or_else(|| art.size_bytes.max(0) as u64);
    let sha256 = art.sha256.clone().unwrap_or_default();
    Some(ChatAttachmentView {
        id: art.id,
        category: category.to_string(),
        name,
        mime,
        bytes,
        width: art.width,
        height: art.height,
        path: art.rel_path.clone(),
        url: format!("/api/operator/attachments/{}", art.id),
        thumb_url: if category == "image" {
            Some(format!("/api/operator/attachments/{}?w=320", art.id))
        } else {
            None
        },
        sha256,
    })
}

/// Fetch an uploaded operator attachment by its immutable `chat_attachments.id`.
pub fn get_operator_attachment(conn: &Connection, id: i64) -> Result<Option<ChatAttachmentView>> {
    conn.query_row(
        "SELECT id, rel_path, category, original_name, mime, width, height, bytes, sha256
         FROM chat_attachments
         WHERE id = ?1",
        params![id],
        |r| {
            let id: i64 = r.get(0)?;
            let rel_path: String = r.get(1)?;
            let category: String = r.get(2)?;
            let original_name: String = r.get(3)?;
            let mime: String = r.get(4)?;
            let width = r.get::<_, Option<i64>>(5)?.map(|v| v.max(0) as u32);
            let height = r.get::<_, Option<i64>>(6)?.map(|v| v.max(0) as u32);
            let bytes = r.get::<_, i64>(7)?.max(0) as u64;
            let sha256: String = r.get(8)?;
            Ok(ChatAttachmentView {
                id,
                category: category.clone(),
                name: original_name,
                mime,
                bytes,
                width,
                height,
                path: rel_path,
                url: format!("/api/operator/attachments/{id}"),
                thumb_url: if category == "image" {
                    Some(format!("/api/operator/attachments/{id}?w=320"))
                } else {
                    None
                },
                sha256,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

/// Validate a chat send's `attachments: [id, ...]` list: max 4 unique positive IDs, every ID
/// must reference an uploaded operator attachment whose canonical file exists under `work/data/`.
pub fn resolve_attachments_for_send(
    ws: &Workspace,
    conn: &Connection,
    ids: &[i64],
) -> std::result::Result<Vec<(ChatAttachmentView, PathBuf)>, String> {
    if ids.len() > MAX_CHAT_ATTACHMENTS {
        return Err(format!(
            "too many attachments (max {MAX_CHAT_ATTACHMENTS})"
        ));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        if id <= 0 {
            return Err(format!("invalid attachment id {id}"));
        }
        if !seen.insert(id) {
            return Err(format!("duplicate attachment id {id}"));
        }
        let Some(view) = get_operator_attachment(conn, id).map_err(|e| e.to_string())? else {
            return Err(format!("unknown or non-attachment artifact id {id}"));
        };
        let Some(abs_path) = crate::summarizer::resolve_safe_artifact_path(ws, &view.path) else {
            return Err(format!("attachment #{id} file missing on disk"));
        };
        out.push((view, abs_path));
    }
    Ok(out)
}

pub fn parse_attachment_ids_json(raw: Option<&str>) -> Vec<i64> {
    raw.and_then(|s| serde_json::from_str::<Vec<i64>>(s).ok())
        .unwrap_or_default()
}

pub fn load_attachments_by_ids(conn: &Connection, ids: &[i64]) -> Vec<ChatAttachmentView> {
    let mut out = Vec::new();
    for &id in ids {
        if let Ok(Some(view)) = get_operator_attachment(conn, id) {
            out.push(view);
        }
    }
    out
}

pub fn format_human_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        let kib = (bytes + 512) / 1024;
        format!("{} KiB", kib.max(1))
    } else {
        format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
    }
}

pub fn format_attachment_delivery_line(att: &ChatAttachmentView, abs_path: &Path) -> String {
    let size_str = format_human_bytes(att.bytes);
    let mime_base = att.mime.split(';').next().unwrap_or(&att.mime).trim();
    if att.category == "image" {
        if let (Some(w), Some(h)) = (att.width, att.height) {
            return format!(
                "Attachment: {} ({mime_base}, {w}x{h}, {size_str}, original: {})",
                abs_path.display(),
                att.name
            );
        }
    }
    format!(
        "Attachment: {} ({mime_base}, {size_str}, original: {})",
        abs_path.display(),
        att.name
    )
}

pub fn format_attachments_auto_subject(atts: &[ChatAttachmentView]) -> String {
    if atts.is_empty() {
        return "Operator message".to_string();
    }
    let all_images = atts.iter().all(|a| a.category == "image");
    if all_images {
        if atts.len() == 1 {
            "[1 screenshot]".to_string()
        } else {
            format!("[{} screenshots]", atts.len())
        }
    } else if atts.len() == 1 {
        format!("[1 file: {}]", atts[0].name)
    } else {
        format!("[{} attachments]", atts.len())
    }
}

/// Quantize a requested thumbnail width `?w=<px>` into at most 2 buckets (`320` or `640`)
/// to prevent arbitrary-width cache-amplification DoS (§9.7). Returns `None` for full original.
pub fn quantize_thumb_width(raw_w: Option<u32>) -> Option<u32> {
    match raw_w {
        Some(1..=320) => Some(320),
        Some(321..=640) => Some(640),
        _ => None,
    }
}

/// Resolve or lazily generate + atomically cache a quantized thumbnail (`320` or `640` px wide)
/// for an uploaded image attachment. Never upscales; falls back to `orig_path` if `orig_width <= bucket`.
pub fn get_or_build_image_thumbnail(
    orig_path: &Path,
    att: &ChatAttachmentView,
    bucket_w: u32,
) -> Result<Vec<u8>> {
    if att.category != "image" {
        return std::fs::read(orig_path).context("failed reading attachment");
    }
    if let Some(ow) = att.width {
        if ow <= bucket_w {
            return std::fs::read(orig_path).context("failed reading original image");
        }
    }
    let ext = if att.mime == "image/jpeg" { "jpg" } else { "png" };
    let thumb_dir = orig_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("thumbs");
    let thumb_key = if att.sha256.is_empty() {
        format!("id{}", att.id)
    } else {
        att.sha256.clone()
    };
    let thumb_path = thumb_dir.join(format!("{thumb_key}_w{bucket_w}.{ext}"));
    if thumb_path.is_file() {
        if let Ok(bytes) = std::fs::read(&thumb_path) {
            return Ok(bytes);
        }
    }

    let orig_bytes = std::fs::read(orig_path).context("failed reading original image")?;
    let fmt = if att.mime == "image/jpeg" {
        ImageFormat::Jpeg
    } else {
        ImageFormat::Png
    };
    let mut reader = ImageReader::with_format(Cursor::new(&orig_bytes), fmt);
    reader.limits(strict_image_limits());
    let img = reader.decode().context("failed decoding stored image for thumb")?;
    if img.width() <= bucket_w {
        return Ok(orig_bytes);
    }
    let scaled_h = (((img.height() as u64) * (bucket_w as u64) + (img.width() as u64 / 2))
        / (img.width() as u64))
        .max(1) as u32;
    let thumb = img.resize(bucket_w, scaled_h, FilterType::Triangle);
    let mut encoded = Vec::new();
    if ext == "png" {
        let enc = PngEncoder::new(&mut encoded);
        if thumb.color().has_alpha() {
            let rgba = thumb.to_rgba8();
            enc.write_image(&rgba, thumb.width(), thumb.height(), image::ExtendedColorType::Rgba8)?;
        } else {
            let rgb = thumb.to_rgb8();
            enc.write_image(&rgb, thumb.width(), thumb.height(), image::ExtendedColorType::Rgb8)?;
        }
    } else {
        let rgb = thumb.to_rgb8();
        let mut enc = JpegEncoder::new_with_quality(&mut encoded, 85);
        enc.encode(&rgb, thumb.width(), thumb.height(), image::ExtendedColorType::Rgb8)?;
    }
    let _ = atomic_write_bytes(&thumb_path, &encoded);
    Ok(encoded)
}

// ---------------------------------------------------------------------------
// Small previews of image artifacts for the chat (`GET /api/artifact-thumb`), so a message never loads a big image.
// The caller has already applied `/api/artifact`'s own path checks. A preview is made from one opened handle: the
// file is identified, read with a hard cap, and checked again before anything is decoded. Finished previews are
// kept in a small cache in this process, so the answer itself can be `no-store` and nothing stays in the browser.
// ---------------------------------------------------------------------------

/// The only widths a preview comes in. Any other `w` is refused, so the endpoint cannot be asked for endless sizes.
pub const ARTIFACT_THUMB_WIDTHS: [u32; 2] = [160, 320];
/// A preview is never more than this many times as tall as it is wide.
const ARTIFACT_THUMB_MAX_ASPECT: u32 = 4;
/// Hard limit: the most bytes ever read from a source (the same cap as `/api/artifact?raw=1`).
const ARTIFACT_THUMB_MAX_SOURCE_BYTES: u64 = 16 * 1024 * 1024;
/// Hard limits, checked from the image's header before any pixel is decoded: each side, and the pixel count
/// (24 million pixels is 96 MiB as RGBA).
const ARTIFACT_THUMB_MAX_DIM: u32 = 8192;
const ARTIFACT_THUMB_MAX_PIXELS: u64 = 24_000_000;
/// Best effort only: the decoders honour this where they can. The hard limits above are what bound the work.
const ARTIFACT_THUMB_MAX_ALLOC_BYTES: u64 = 96 * 1024 * 1024;
/// Previews being made at once. A request beyond this waits for a place, up to `ARTIFACT_THUMB_WAIT`. At most
/// `ARTIFACT_THUMB_MAX_WAITING` requests wait at once; more than that, or a wait that runs out, is a 503.
const ARTIFACT_THUMB_MAX_BUSY: usize = 2;
const ARTIFACT_THUMB_MAX_WAITING: usize = 64;
const ARTIFACT_THUMB_WAIT: std::time::Duration = std::time::Duration::from_secs(12);
/// The cache of finished previews: at most this many bytes and this many entries, least recently used first out.
const ARTIFACT_THUMB_CACHE_BYTES: usize = 8 * 1024 * 1024;
const ARTIFACT_THUMB_CACHE_ENTRIES: usize = 256;

static ARTIFACT_THUMB_GATE: ThumbGate = ThumbGate::new(ARTIFACT_THUMB_MAX_WAITING, ARTIFACT_THUMB_WAIT);
static ARTIFACT_THUMB_CACHE: std::sync::Mutex<ThumbCache> = std::sync::Mutex::new(ThumbCache::new());

#[derive(Debug, PartialEq, Eq)]
pub struct ThumbError {
    pub status: u16,
    pub message: &'static str,
}

impl ThumbError {
    fn new(status: u16, message: &'static str) -> Self {
        ThumbError { status, message }
    }
}

/// `?w=`: exactly one of the fixed widths, or nothing.
pub fn artifact_thumb_width(raw: Option<&str>) -> Option<u32> {
    let w = raw?.trim().parse::<u32>().ok()?;
    ARTIFACT_THUMB_WIDTHS.contains(&w).then_some(w)
}

/// Whether the name says raster image. SVG is not one: it is never decoded or served here.
pub fn is_thumbable_artifact(path: &Path) -> bool {
    let ext = path.extension().and_then(|e| e.to_str()).map(|e| e.to_ascii_lowercase()).unwrap_or_default();
    matches!(ext.as_str(), "png" | "jpg" | "jpeg" | "gif" | "webp")
}

/// Which file, in which state, at which width: taken from the opened handle, never from the path. A file that is
/// replaced or rewritten gets another identity (inode, size, or one of its two change times), so an old preview is
/// never served for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ThumbIdentity {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_ns: i128,
    ctime_ns: i128,
    w: u32,
}

impl ThumbIdentity {
    fn of(meta: &std::fs::Metadata, w: u32) -> ThumbIdentity {
        use std::os::unix::fs::MetadataExt;
        ThumbIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.len(),
            mtime_ns: meta.mtime() as i128 * 1_000_000_000 + meta.mtime_nsec() as i128,
            ctime_ns: meta.ctime() as i128 * 1_000_000_000 + meta.ctime_nsec() as i128,
            w,
        }
    }
}

/// Finished previews, least recently used first out, bounded in bytes and in entries.
struct ThumbCache {
    entries: Vec<(ThumbIdentity, std::sync::Arc<Vec<u8>>)>, // most recently used last
    bytes: usize,
    hits: u64,
}

impl ThumbCache {
    const fn new() -> ThumbCache {
        ThumbCache { entries: Vec::new(), bytes: 0, hits: 0 }
    }
    fn get(&mut self, id: &ThumbIdentity) -> Option<std::sync::Arc<Vec<u8>>> {
        let at = self.entries.iter().position(|(k, _)| k == id)?;
        let hit = self.entries.remove(at);
        let png = std::sync::Arc::clone(&hit.1);
        self.entries.push(hit);
        self.hits += 1;
        Some(png)
    }
    fn put(&mut self, id: ThumbIdentity, png: std::sync::Arc<Vec<u8>>, max_bytes: usize, max_entries: usize) {
        if png.len() > max_bytes {
            return; // one preview larger than the whole cache is simply not kept
        }
        if let Some(at) = self.entries.iter().position(|(k, _)| *k == id) {
            self.bytes -= self.entries.remove(at).1.len();
        }
        self.bytes += png.len();
        self.entries.push((id, png));
        while self.bytes > max_bytes || self.entries.len() > max_entries {
            self.bytes -= self.entries.remove(0).1.len();
        }
    }
}

/// The few places for previews being made, and the bounded line of requests waiting for one.
struct ThumbGate {
    /// (previews being made, requests waiting)
    state: std::sync::Mutex<(usize, usize)>,
    freed: std::sync::Condvar,
    max_waiting: usize,
    wait: std::time::Duration,
}
impl ThumbGate {
    const fn new(max_waiting: usize, wait: std::time::Duration) -> ThumbGate {
        ThumbGate { state: std::sync::Mutex::new((0, 0)), freed: std::sync::Condvar::new(), max_waiting, wait }
    }
    /// A place, at once if one is free, otherwise after waiting for one. `None`: the line is full, or the wait ran out.
    fn take(&self) -> Option<ThumbSlot<'_>> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.0 >= ARTIFACT_THUMB_MAX_BUSY {
            if st.1 >= self.max_waiting {
                return None;
            }
            st.1 += 1;
            let (back, _) = self
                .freed
                .wait_timeout_while(st, self.wait, |s| s.0 >= ARTIFACT_THUMB_MAX_BUSY)
                .unwrap_or_else(|e| e.into_inner());
            st = back;
            st.1 -= 1;
            if st.0 >= ARTIFACT_THUMB_MAX_BUSY {
                return None;
            }
        }
        st.0 += 1;
        Some(ThumbSlot(self))
    }
}
/// One place for a preview being made. Given back when dropped, and one waiting request is woken.
struct ThumbSlot<'a>(&'a ThumbGate);
impl Drop for ThumbSlot<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner()).0 -= 1;
        self.0.freed.notify_one();
    }
}

/// Read the whole source from the handle it was identified by, never more than the cap plus one byte. The size is
/// checked on what was actually read, and the handle is looked at again afterwards: a file that grew, shrank or was
/// rewritten meanwhile is refused, so what gets decoded is exactly the file that was identified.
fn read_thumb_source(file: &mut std::fs::File, seen: &ThumbIdentity) -> std::result::Result<Vec<u8>, ThumbError> {
    let mut bytes = Vec::new();
    Read::take(&mut *file, ARTIFACT_THUMB_MAX_SOURCE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ThumbError::new(404, "artifact not found"))?;
    if bytes.len() as u64 > ARTIFACT_THUMB_MAX_SOURCE_BYTES {
        return Err(ThumbError::new(413, "image artifact exceeds the 16 MiB preview limit"));
    }
    let after = file.metadata().map_err(|_| ThumbError::new(404, "artifact not found"))?;
    if bytes.len() as u64 != seen.size || ThumbIdentity::of(&after, seen.w) != *seen {
        return Err(ThumbError::new(503, "the image changed while it was being read; try again"));
    }
    Ok(bytes)
}

/// A PNG preview `w` pixels wide (never wider than the image itself), with every bit of metadata dropped.
/// Refused: a name that is not png, jpg, gif or webp (415); a source over 16 MiB, or an image over 8192 pixels a
/// side or 24 million pixels (413, hard limits); an image a decoder says needs more than 96 MiB (413, best effort);
/// bytes that are not one of those formats (415) or do not decode (422); a file that changes while it is read, or
/// too many previews being made at once (503: ask again).
pub fn build_artifact_thumb(path: &Path, w: u32) -> std::result::Result<std::sync::Arc<Vec<u8>>, ThumbError> {
    build_artifact_thumb_in(path, w, &ARTIFACT_THUMB_GATE, &ARTIFACT_THUMB_CACHE)
}

fn build_artifact_thumb_in(
    path: &Path,
    w: u32,
    gate: &ThumbGate,
    cache: &std::sync::Mutex<ThumbCache>,
) -> std::result::Result<std::sync::Arc<Vec<u8>>, ThumbError> {
    if !ARTIFACT_THUMB_WIDTHS.contains(&w) {
        return Err(ThumbError::new(400, "w must be 160 or 320"));
    }
    if !is_thumbable_artifact(path) {
        return Err(ThumbError::new(415, "only png, jpg, gif and webp images have previews"));
    }
    let mut file = std::fs::File::open(path).map_err(|_| ThumbError::new(404, "artifact not found"))?;
    let meta = file.metadata().map_err(|_| ThumbError::new(404, "artifact not found"))?;
    if !meta.is_file() {
        return Err(ThumbError::new(404, "artifact not found"));
    }
    if meta.len() > ARTIFACT_THUMB_MAX_SOURCE_BYTES {
        return Err(ThumbError::new(413, "image artifact exceeds the 16 MiB preview limit"));
    }
    let id = ThumbIdentity::of(&meta, w);
    if let Some(png) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(&id) {
        return Ok(png);
    }
    let Some(_slot) = gate.take() else {
        return Err(ThumbError::new(503, "too many previews are being made; try again"));
    };
    // a request that waited may find that the one ahead of it made this very preview
    if let Some(png) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(&id) {
        return Ok(png);
    }
    let bytes = read_thumb_source(&mut file, &id)?;
    let format = ImageReader::new(Cursor::new(&bytes))
        .with_guessed_format()
        .ok()
        .and_then(|r| r.format())
        .filter(|f| matches!(f, ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::Gif | ImageFormat::WebP))
        .ok_or(ThumbError::new(415, "not a png, jpg, gif or webp image"))?; // whatever its name says
    // Hard limit, from the header alone: nothing is decoded for an image that is too large.
    let (iw, ih) = ImageReader::with_format(Cursor::new(&bytes), format)
        .into_dimensions()
        .map_err(|_| ThumbError::new(422, "image could not be decoded"))?;
    if iw > ARTIFACT_THUMB_MAX_DIM || ih > ARTIFACT_THUMB_MAX_DIM || iw as u64 * ih as u64 > ARTIFACT_THUMB_MAX_PIXELS {
        return Err(ThumbError::new(413, "image is over 8192 pixels a side or 24 million pixels"));
    }
    let mut reader = ImageReader::with_format(Cursor::new(&bytes), format);
    let mut limits = Limits::default();
    limits.max_image_width = Some(ARTIFACT_THUMB_MAX_DIM);
    limits.max_image_height = Some(ARTIFACT_THUMB_MAX_DIM);
    limits.max_alloc = Some(ARTIFACT_THUMB_MAX_ALLOC_BYTES); // best effort: see the constant
    reader.limits(limits);
    let img = reader.decode().map_err(|e| match e {
        image::ImageError::Limits(_) => ThumbError::new(413, "the decoder says this image needs too much memory to preview"),
        _ => ThumbError::new(422, "image could not be decoded"),
    })?;
    let small = if img.width() > w || img.height() > w * ARTIFACT_THUMB_MAX_ASPECT {
        img.resize(w, w * ARTIFACT_THUMB_MAX_ASPECT, FilterType::Triangle) // fits inside w by 4w, keeping its shape
    } else {
        img
    };
    let mut out = Vec::new();
    let enc = PngEncoder::new(&mut out);
    let done = if small.color().has_alpha() {
        enc.write_image(&small.to_rgba8(), small.width(), small.height(), image::ExtendedColorType::Rgba8)
    } else {
        enc.write_image(&small.to_rgb8(), small.width(), small.height(), image::ExtendedColorType::Rgb8)
    };
    done.map_err(|_| ThumbError::new(422, "image could not be encoded"))?;
    let png = std::sync::Arc::new(out);
    cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .put(id, std::sync::Arc::clone(&png), ARTIFACT_THUMB_CACHE_BYTES, ARTIFACT_THUMB_CACHE_ENTRIES);
    Ok(png)
}

#[cfg(test)]
mod thumb_tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// A gate of a test's own: `waiting` requests may wait, each for `ms`.
    fn gate(waiting: usize, ms: u64) -> ThumbGate {
        ThumbGate::new(waiting, Duration::from_millis(ms))
    }
    fn until(what: &str, f: impl Fn() -> bool) {
        let t = Instant::now();
        while !f() {
            assert!(t.elapsed() < Duration::from_secs(20), "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn png(path: &Path, w: u32, h: u32, alpha: bool) {
        let img = if alpha {
            image::DynamicImage::ImageRgba8(image::RgbaImage::from_fn(w, h, |x, y| image::Rgba([(x % 256) as u8, (y % 256) as u8, 90, if x < w / 2 { 255 } else { 40 }])))
        } else {
            image::DynamicImage::ImageRgb8(image::RgbImage::from_fn(w, h, |x, y| image::Rgb([(x % 256) as u8, (y % 256) as u8, 90])))
        };
        img.save_with_format(path, ImageFormat::Png).unwrap();
    }
    fn size(bytes: &[u8]) -> (u32, u32, bool) {
        assert_eq!(image::guess_format(bytes).unwrap(), ImageFormat::Png, "a preview is always a PNG");
        let img = image::load_from_memory(bytes).unwrap();
        (img.width(), img.height(), img.color().has_alpha())
    }
    /// Each call has its own count of previews in the making and its own cache, so tests running side by side never
    /// refuse each other or see each other's previews.
    fn thumb(path: &Path, w: u32) -> std::result::Result<Arc<Vec<u8>>, ThumbError> {
        build_artifact_thumb_in(path, w, &gate(0, 0), &Mutex::new(ThumbCache::new()))
    }

    #[test]
    fn artifact_thumb_widths_are_a_fixed_set() {
        assert_eq!(artifact_thumb_width(Some("160")), Some(160));
        assert_eq!(artifact_thumb_width(Some(" 320 ")), Some(320));
        for bad in [None, Some(""), Some("0"), Some("161"), Some("200"), Some("640"), Some("4096"), Some("-160"), Some("160px"), Some("1e2"), Some("99999999999")] {
            assert_eq!(artifact_thumb_width(bad), None, "{bad:?}");
        }
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("a.png");
        png(&p, 40, 20, false);
        assert_eq!(thumb(&p, 200), Err(ThumbError::new(400, "w must be 160 or 320")));
    }

    #[test]
    fn artifact_thumb_is_a_small_png_of_each_raster_format_and_keeps_its_shape() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("wide.png");
        png(&p, 640, 400, false);
        assert_eq!(size(&thumb(&p, 160).unwrap()), (160, 100, false));
        assert_eq!(size(&thumb(&p, 320).unwrap()), (320, 200, false));
        assert!(thumb(&p, 160).unwrap().len() < std::fs::metadata(&p).unwrap().len() as usize);

        let small = tmp.path().join("small.png");
        png(&small, 90, 60, true);
        assert_eq!(size(&thumb(&small, 160).unwrap()), (90, 60, true), "never made bigger; transparency kept");
        let tall = tmp.path().join("tall.png");
        png(&tall, 100, 3000, false);
        let (tw, th, _) = size(&thumb(&tall, 160).unwrap());
        assert!(th == 640 && (20..=22).contains(&tw), "a very tall image is fitted into w by 4w: {tw}x{th}");

        let src = image::DynamicImage::ImageRgb8(image::RgbImage::from_fn(400, 200, |x, y| image::Rgb([(x % 256) as u8, (y % 256) as u8, 7])));
        for (name, fmt) in [("a.jpg", ImageFormat::Jpeg), ("a.JPEG", ImageFormat::Jpeg), ("a.gif", ImageFormat::Gif), ("a.webp", ImageFormat::WebP)] {
            let q = tmp.path().join(name);
            src.save_with_format(&q, fmt).unwrap();
            assert_eq!(size(&thumb(&q, 160).unwrap()).0, 160, "{name}");
        }
        // a JPEG's comment block is not carried into the preview
        let mut jpeg = std::fs::read(tmp.path().join("a.jpg")).unwrap();
        let note = b"SECRET-CAMERA-NOTE";
        let mut seg = vec![0xFF, 0xFE, 0, (note.len() + 2) as u8];
        seg.extend_from_slice(note);
        jpeg.splice(2..2, seg);
        let noted = tmp.path().join("noted.jpg");
        std::fs::write(&noted, &jpeg).unwrap();
        assert!(jpeg.windows(note.len()).any(|w| w == note));
        let out = thumb(&noted, 160).unwrap();
        assert!(!out.windows(note.len()).any(|w| w == note), "metadata is dropped");
    }

    #[test]
    fn artifact_thumb_refuses_what_is_not_a_small_enough_raster_image() {
        let tmp = tempfile::tempdir().unwrap();
        let svg = tmp.path().join("d.svg");
        std::fs::write(&svg, "<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>").unwrap();
        assert_eq!(thumb(&svg, 160).unwrap_err().status, 415, "SVG is never decoded");
        let md = tmp.path().join("report.md");
        std::fs::write(&md, "# report").unwrap();
        assert_eq!(thumb(&md, 160).unwrap_err().status, 415);
        for (name, body) in [("fake.png", &b"<svg><script>alert(1)</script></svg>"[..]), ("text.jpg", b"just some words"), ("empty.png", b"")] {
            let p = tmp.path().join(name);
            std::fs::write(&p, body).unwrap();
            assert_eq!(thumb(&p, 160).unwrap_err().status, 415, "{name}: not an image whatever its name says");
        }
        let cut = tmp.path().join("cut.png");
        png(&cut, 300, 300, false);
        let whole = std::fs::read(&cut).unwrap();
        std::fs::write(&cut, &whole[..whole.len() / 2]).unwrap();
        assert_eq!(thumb(&cut, 160).unwrap_err().status, 422, "a broken image");
        assert_eq!(thumb(&tmp.path().join("none.png"), 160).unwrap_err().status, 404);
        let dir = tmp.path().join("folder.png");
        std::fs::create_dir(&dir).unwrap();
        assert_eq!(thumb(&dir, 160).unwrap_err().status, 404, "a folder is not a file, whatever it is called");

        // hard limits, from the header: a side over 8192, or more than 24 million pixels
        let hard = ThumbError::new(413, "image is over 8192 pixels a side or 24 million pixels");
        let wide = tmp.path().join("wide.png");
        png(&wide, ARTIFACT_THUMB_MAX_DIM + 1, 4, false);
        assert_eq!(thumb(&wide, 160).unwrap_err(), hard);
        let tall = tmp.path().join("tall.png");
        png(&tall, 4, ARTIFACT_THUMB_MAX_DIM + 1, false);
        assert_eq!(thumb(&tall, 160).unwrap_err(), hard);
        let ok = tmp.path().join("edge.png");
        png(&ok, ARTIFACT_THUMB_MAX_DIM, 4, false);
        assert_eq!(size(&thumb(&ok, 160).unwrap()).0, 160, "exactly at the side limit is fine");
        // 6000 x 4001 is inside the side limit and over the pixel limit
        let many = tmp.path().join("many.png");
        image::GrayImage::new(6000, 4001).save_with_format(&many, ImageFormat::Png).unwrap();
        assert!(6000u64 * 4001 > ARTIFACT_THUMB_MAX_PIXELS);
        assert_eq!(thumb(&many, 160).unwrap_err(), hard);
        let under = tmp.path().join("under.png");
        image::GrayImage::new(6000, 4000).save_with_format(&under, ImageFormat::Png).unwrap();
        assert_eq!(size(&thumb(&under, 160).unwrap()).0, 160, "exactly 24 million pixels is fine");

        // hard limit: the source is never read past 16 MiB
        let big = tmp.path().join("big.png");
        std::fs::File::create(&big).unwrap().set_len(ARTIFACT_THUMB_MAX_SOURCE_BYTES + 1).unwrap();
        assert_eq!(thumb(&big, 160).unwrap_err(), ThumbError::new(413, "image artifact exceeds the 16 MiB preview limit"));
    }

    /// Review #675: the size check is made on the bytes read from the one opened handle, not on an earlier look.
    #[test]
    fn artifact_thumb_source_is_read_bounded_from_one_handle_and_checked_again() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("a.png");
        png(&p, 64, 64, false);
        let original = std::fs::read(&p).unwrap();

        // unchanged: exactly the file
        let mut f = std::fs::File::open(&p).unwrap();
        let id = ThumbIdentity::of(&f.metadata().unwrap(), 160);
        assert_eq!(read_thumb_source(&mut f, &id).unwrap(), original);

        // it grows past the cap after it was identified as small: the read stops at the cap plus one and is refused
        let mut f = std::fs::File::open(&p).unwrap();
        let id = ThumbIdentity::of(&f.metadata().unwrap(), 160);
        std::fs::OpenOptions::new().write(true).open(&p).unwrap().set_len(ARTIFACT_THUMB_MAX_SOURCE_BYTES * 3).unwrap();
        assert_eq!(read_thumb_source(&mut f, &id).unwrap_err(), ThumbError::new(413, "image artifact exceeds the 16 MiB preview limit"));

        // it grows a little, shrinks, or is rewritten at the same size: not the file that was identified
        for change in ["grow", "shrink", "rewrite"] {
            std::fs::write(&p, &original).unwrap();
            let mut f = std::fs::File::open(&p).unwrap();
            let id = ThumbIdentity::of(&f.metadata().unwrap(), 160);
            match change {
                "grow" => std::fs::OpenOptions::new().append(true).open(&p).unwrap().write_all(b"more").unwrap(),
                "shrink" => std::fs::OpenOptions::new().write(true).open(&p).unwrap().set_len(10).unwrap(),
                _ => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    let mut other = original.clone();
                    other.reverse();
                    std::fs::OpenOptions::new().write(true).open(&p).unwrap().write_all(&other).unwrap();
                }
            }
            assert_eq!(read_thumb_source(&mut f, &id).unwrap_err().status, 503, "{change}: refused, to be asked for again");
        }

        // replaced by another file under the same name: the handle still reads the file that was identified
        std::fs::write(&p, &original).unwrap();
        let mut f = std::fs::File::open(&p).unwrap();
        let id = ThumbIdentity::of(&f.metadata().unwrap(), 160);
        let other = tmp.path().join("other.png");
        png(&other, 300, 10, false);
        std::fs::rename(&other, &p).unwrap();
        assert_ne!(ThumbIdentity::of(&std::fs::metadata(&p).unwrap(), 160), id, "another file has another identity");
        // the old file's link count changed with the rename, which moves its ctime: it is refused rather than guessed at
        let again = read_thumb_source(&mut f, &id);
        assert!(again == Ok(original.clone()) || again.as_ref().unwrap_err().status == 503, "{again:?}");
    }

    #[test]
    fn artifact_thumb_identity_is_the_file_its_state_and_the_width() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("a.png");
        png(&p, 64, 64, false);
        let m = std::fs::metadata(&p).unwrap();
        let id = ThumbIdentity::of(&m, 160);
        assert_eq!(id, ThumbIdentity::of(&std::fs::metadata(&p).unwrap(), 160));
        assert_ne!(id, ThumbIdentity::of(&m, 320), "each width is its own preview");
        let copy = tmp.path().join("b.png");
        std::fs::copy(&p, &copy).unwrap();
        assert_ne!(id, ThumbIdentity::of(&std::fs::metadata(&copy).unwrap(), 160), "the same bytes in another file");
        let linked = tmp.path().join("link.png");
        std::os::unix::fs::symlink(&p, &linked).unwrap();
        assert_eq!(id, ThumbIdentity::of(&std::fs::metadata(&linked).unwrap(), 160), "the same file by another name");
        std::thread::sleep(std::time::Duration::from_millis(20));
        png(&p, 64, 64, false); // rewritten with the same bytes and size: its change times moved
        assert_ne!(id, ThumbIdentity::of(&std::fs::metadata(&p).unwrap(), 160));
    }

    /// Review #675: previews are kept on the server, bounded, so the answer can be no-store.
    #[test]
    fn artifact_thumb_cache_serves_repeats_follows_the_file_and_stays_bounded() {
        let tmp = tempfile::tempdir().unwrap();
        let (busy, cache) = (gate(0, 0), Mutex::new(ThumbCache::new()));
        let p = tmp.path().join("a.png");
        png(&p, 640, 400, false);
        let first = build_artifact_thumb_in(&p, 160, &busy, &cache).unwrap();
        assert_eq!(cache.lock().unwrap().hits, 0);
        let second = build_artifact_thumb_in(&p, 160, &busy, &cache).unwrap();
        assert!(Arc::ptr_eq(&first, &second), "the second ask is the kept preview, not made again");
        assert_eq!(cache.lock().unwrap().hits, 1);
        // a kept preview needs no place in the queue of previews being made
        let (a, b) = (busy.take(), busy.take());
        assert!(build_artifact_thumb_in(&p, 160, &busy, &cache).is_ok(), "served while both places are taken");
        assert_eq!(build_artifact_thumb_in(&p, 320, &busy, &cache).unwrap_err().status, 503, "a preview not yet made is not");
        drop((a, b));
        assert_eq!(size(&build_artifact_thumb_in(&p, 320, &busy, &cache).unwrap()).0, 320, "each width is kept separately");
        assert_eq!(cache.lock().unwrap().entries.len(), 2);

        // the file changes: the kept preview is not served for it
        std::thread::sleep(std::time::Duration::from_millis(20));
        png(&p, 320, 320, false);
        assert_eq!(size(&build_artifact_thumb_in(&p, 160, &busy, &cache).unwrap()), (160, 160, false));
        // a refusal is never kept
        let bad = tmp.path().join("fake.png");
        std::fs::write(&bad, "not an image").unwrap();
        let before = cache.lock().unwrap().entries.len();
        assert_eq!(build_artifact_thumb_in(&bad, 160, &busy, &cache).unwrap_err().status, 415);
        assert_eq!(cache.lock().unwrap().entries.len(), before);

        // bounded in entries and in bytes; the least recently used goes first
        let mut c = ThumbCache::new();
        let key = |n: u64| ThumbIdentity { dev: 1, ino: n, size: 1, mtime_ns: 0, ctime_ns: 0, w: 160 };
        for n in 0..5 {
            c.put(key(n), Arc::new(vec![0u8; 100]), 1000, 3);
        }
        assert_eq!(c.entries.iter().map(|(k, _)| k.ino).collect::<Vec<_>>(), [2, 3, 4], "at most three entries");
        assert!(c.get(&key(2)).is_some());
        c.put(key(5), Arc::new(vec![0u8; 100]), 1000, 3);
        assert_eq!(c.entries.iter().map(|(k, _)| k.ino).collect::<Vec<_>>(), [4, 2, 5], "the one just used is kept");
        c.put(key(6), Arc::new(vec![0u8; 850]), 1000, 3);
        assert_eq!(c.entries.iter().map(|(k, _)| k.ino).collect::<Vec<_>>(), [5, 6], "at most 1000 bytes");
        assert_eq!(c.bytes, 950);
        c.put(key(7), Arc::new(vec![0u8; 1001]), 1000, 3);
        assert_eq!(c.entries.len(), 2, "a preview larger than the whole cache is not kept, and evicts nothing");
        c.put(key(6), Arc::new(vec![0u8; 10]), 1000, 3);
        assert_eq!((c.entries.len(), c.bytes), (2, 110), "putting the same key again replaces it");
        assert!(ARTIFACT_THUMB_CACHE_BYTES <= 16 * 1024 * 1024 && ARTIFACT_THUMB_CACHE_ENTRIES <= 1024);
    }

    /// TJ #8614: a request beyond the two places waits for one and is then served; the browser needs no queue of its own.
    #[test]
    fn artifact_thumb_third_request_at_once_waits_then_succeeds() {
        let (g, cache) = (gate(64, 20_000), Mutex::new(ThumbCache::new()));
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("a.png");
        png(&p, 20, 20, false);
        let (a, b) = (g.take(), g.take());
        assert!(a.is_some() && b.is_some());
        std::thread::scope(|s| {
            let third = s.spawn(|| build_artifact_thumb_in(&p, 160, &g, &cache));
            until("the third request to wait", || g.state.lock().unwrap().1 == 1);
            std::thread::sleep(Duration::from_millis(50));
            assert!(!third.is_finished(), "it waits while both places are taken: no 503");
            assert_eq!(cache.lock().unwrap().entries.len(), 0, "and makes nothing meanwhile");
            drop(a);
            assert_eq!(size(&third.join().unwrap().expect("served once a place came free")).0, 20);
        });
        drop(b);
        assert_eq!(*g.state.lock().unwrap(), (0, 0), "every place is given back, and nobody is left waiting");
        // after an error too
        let bad = tmp.path().join("fake.png");
        std::fs::write(&bad, "not an image").unwrap();
        assert_eq!(build_artifact_thumb_in(&bad, 160, &g, &cache).unwrap_err().status, 415);
        assert_eq!(*g.state.lock().unwrap(), (0, 0));
        // two requests for the same new picture: the one that waited is given what the first made
        let q = tmp.path().join("q.png");
        png(&q, 30, 30, false);
        let (a, b) = (g.take(), g.take());
        std::thread::scope(|s| {
            let (one, two) = (s.spawn(|| build_artifact_thumb_in(&q, 160, &g, &cache)), s.spawn(|| build_artifact_thumb_in(&q, 160, &g, &cache)));
            until("both to wait", || g.state.lock().unwrap().1 == 2);
            drop(a);
            let (one, two) = (one.join().unwrap().unwrap(), two.join().unwrap().unwrap());
            assert!(Arc::ptr_eq(&one, &two), "made once");
        });
        drop(b);
    }

    /// The wait and the line of waiting requests are both bounded: a flood is refused, not piled up.
    #[test]
    fn artifact_thumb_waiting_is_bounded_in_number_and_in_time() {
        let cache = Mutex::new(ThumbCache::new());
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("a.png");
        png(&p, 20, 20, false);
        let busy = ThumbError::new(503, "too many previews are being made; try again");
        // in number: with room for two to wait, the third request beyond the places is refused at once
        let g = gate(2, 20_000);
        let (a, b) = (g.take(), g.take());
        std::thread::scope(|s| {
            let waiting = [s.spawn(|| g.take().is_some()), s.spawn(|| g.take().is_some())];
            until("two to wait", || g.state.lock().unwrap().1 == 2);
            let t = Instant::now();
            assert_eq!(build_artifact_thumb_in(&p, 160, &g, &cache).unwrap_err(), busy);
            assert!(t.elapsed() < Duration::from_secs(5), "refused without waiting");
            assert_eq!(g.state.lock().unwrap().1, 2, "the refused one never joined the line");
            drop((a, b));
            for w in waiting {
                assert!(w.join().unwrap(), "those in the line are served");
            }
        });
        assert_eq!(*g.state.lock().unwrap(), (0, 0));
        // in time: a wait that runs out is a 503, and leaves the line
        let g = gate(2, 40);
        let (a, b) = (g.take(), g.take());
        let t = Instant::now();
        assert_eq!(build_artifact_thumb_in(&p, 160, &g, &cache).unwrap_err(), busy);
        assert!(t.elapsed() >= Duration::from_millis(40));
        assert_eq!(*g.state.lock().unwrap(), (2, 0));
        drop((a, b));
        assert!(build_artifact_thumb_in(&p, 160, &g, &cache).is_ok(), "a place given back is used");
        // what ships: two places, a wait of 10 to 15 seconds, a bounded line
        assert_eq!(ARTIFACT_THUMB_MAX_BUSY, 2);
        assert!((10..=15).contains(&ARTIFACT_THUMB_WAIT.as_secs()) && ARTIFACT_THUMB_MAX_WAITING <= 64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{ImageBuffer, Rgba};

    fn make_png_with_text_chunk(w: u32, h: u32, secret_text: &str) -> Vec<u8> {
        let img: ImageBuffer<Rgba<u8>, Vec<u8>> =
            ImageBuffer::from_pixel(w, h, Rgba([40, 120, 220, 255]));
        let mut raw = Vec::new();
        let enc = PngEncoder::new(&mut raw);
        enc.write_image(&img, w, h, image::ExtendedColorType::Rgba8)
            .unwrap();
        // Inject a PNG tEXt chunk right before the trailing IEND chunk (last 12 bytes)
        let iend_pos = raw.len() - 12;
        let mut data = b"Comment\0".to_vec();
        data.extend_from_slice(secret_text.as_bytes());
        let mut chunk = Vec::new();
        chunk.extend_from_slice(&(data.len() as u32).to_be_bytes());
        chunk.extend_from_slice(b"tEXt");
        chunk.extend_from_slice(&data);
        // CRC32 over type + data (IEEE 802.3)
        let mut crc: u32 = 0xffff_ffff;
        for &b in b"tEXt".iter().chain(data.iter()) {
            crc ^= b as u32;
            for _ in 0..8 {
                crc = if (crc & 1) != 0 {
                    (crc >> 1) ^ 0xedb8_8320
                } else {
                    crc >> 1
                };
            }
        }
        chunk.extend_from_slice(&(!crc).to_be_bytes());
        let mut out = Vec::with_capacity(raw.len() + chunk.len());
        out.extend_from_slice(&raw[..iend_pos]);
        out.extend_from_slice(&chunk);
        out.extend_from_slice(&raw[iend_pos..]);
        out
    }

    fn make_jpeg_with_exif_app1(w: u32, h: u32, exif_marker: &str) -> Vec<u8> {
        let img = image::RgbImage::from_pixel(w, h, image::Rgb([200, 80, 40]));
        let mut raw = Vec::new();
        let mut enc = JpegEncoder::new_with_quality(&mut raw, 90);
        enc.encode(&img, w, h, image::ExtendedColorType::Rgb8)
            .unwrap();
        // Inject APP1 EXIF segment right after SOI (FF D8)
        let mut payload = b"Exif\0\0".to_vec();
        payload.extend_from_slice(exif_marker.as_bytes());
        let seg_len = (payload.len() + 2) as u16;
        let mut out = Vec::with_capacity(raw.len() + payload.len() + 4);
        out.extend_from_slice(&raw[..2]);
        out.extend_from_slice(&[0xFF, 0xE1]);
        out.extend_from_slice(&seg_len.to_be_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&raw[2..]);
        out
    }

    #[test]
    fn test_sanitize_upload_filename_and_quantize_thumb() {
        assert_eq!(
            sanitize_upload_filename(Some("../../etc/my%20shot.png")).as_deref(),
            Some("my shot.png")
        );
        assert_eq!(
            sanitize_upload_filename(Some("C:\\Users\\tj\\.hidden\"bad;.log")).as_deref(),
            Some("hiddenbad.log")
        );
        assert_eq!(sanitize_upload_filename(Some("...")), None);
        assert_eq!(quantize_thumb_width(None), None);
        assert_eq!(quantize_thumb_width(Some(0)), None);
        assert_eq!(quantize_thumb_width(Some(1)), Some(320));
        assert_eq!(quantize_thumb_width(Some(320)), Some(320));
        assert_eq!(quantize_thumb_width(Some(321)), Some(640));
        assert_eq!(quantize_thumb_width(Some(640)), Some(640));
        assert_eq!(quantize_thumb_width(Some(641)), None);
    }

    #[test]
    fn test_image_upload_strips_metadata_downscales_and_thumbs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        let cfg = "[project]\nname = \"test\"\nmaster = \"agy\"\n";
        let ws = Workspace {
            repo_root: root.clone(),
            config_path: root.join("peerswarm.toml"),
            config: toml::from_str(cfg).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: root.join("peerswarm.state"),
            work_dir: root.join("peerswarm.state/work"),
            db_path: root.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: root.join("peerswarm.state/caches"),
            data_dir: root.join("peerswarm.state/work/data"),
            peers_dir: root.join("peerswarm.state/peers"),
            sessions_path: root.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: root.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();

        // 1. PNG with tEXt metadata -> stripped on re-encode
        let png_marker = "GPS_SECRET_PNG_TEXT_MARKER_991";
        let png_bytes = make_png_with_text_chunk(1000, 500, png_marker);
        assert!(png_bytes.windows(png_marker.len()).any(|w| w == png_marker.as_bytes()));
        let att_png = upload_operator_attachment(
            &ws,
            &conn,
            &png_bytes,
            "image/png; charset=binary",
            Some("shot.png"),
        )
        .unwrap();
        assert_eq!(att_png.category, "image");
        assert_eq!(att_png.mime, "image/png");
        assert_eq!(att_png.width, Some(1000));
        assert_eq!(att_png.height, Some(500));
        let stored_png_path = ws.work_dir.join(&att_png.path);
        let stored_png = std::fs::read(&stored_png_path).unwrap();
        assert!(
            !stored_png.windows(png_marker.len()).any(|w| w == png_marker.as_bytes()),
            "PNG tEXt metadata must be stripped!"
        );

        // Quantized 320px thumbnail -> valid 320x160 PNG
        let thumb_bytes = get_or_build_image_thumbnail(&stored_png_path, &att_png, 320).unwrap();
        let thumb_img = image::load_from_memory(&thumb_bytes).unwrap();
        assert_eq!(thumb_img.width(), 320);
        assert_eq!(thumb_img.height(), 160);

        // 2. JPEG with EXIF APP1 -> stripped on re-encode
        let exif_marker = "EXIF_GPS_SECRET_COORDS_7788";
        let jpg_bytes = make_jpeg_with_exif_app1(320, 240, exif_marker);
        assert!(jpg_bytes.windows(exif_marker.len()).any(|w| w == exif_marker.as_bytes()));
        let att_jpg = upload_operator_attachment(
            &ws,
            &conn,
            &jpg_bytes,
            "image/jpeg",
            Some("photo.jpg"),
        )
        .unwrap();
        assert_eq!(att_jpg.mime, "image/jpeg");
        let stored_jpg = std::fs::read(ws.work_dir.join(&att_jpg.path)).unwrap();
        assert!(
            !stored_jpg.windows(exif_marker.len()).any(|w| w == exif_marker.as_bytes()),
            "JPEG EXIF APP1 metadata must be stripped!"
        );

        // 3. WebP (opaque) -> re-encoded to JPEG; GIF -> re-encoded to PNG
        let webp_img = image::DynamicImage::ImageRgb8(image::RgbImage::from_pixel(
            64,
            48,
            image::Rgb([10, 200, 30]),
        ));
        let mut webp_buf = Vec::new();
        webp_img
            .write_to(&mut Cursor::new(&mut webp_buf), ImageFormat::WebP)
            .unwrap();
        let att_webp = upload_operator_attachment(
            &ws,
            &conn,
            &webp_buf,
            "image/webp",
            Some("photo.webp"),
        )
        .unwrap();
        assert_eq!(att_webp.mime, "image/jpeg");
        assert_eq!(att_webp.name, "photo.jpg");
        assert_eq!(att_webp.width, Some(64));

        let mut gif_buf = Vec::new();
        webp_img
            .write_to(&mut Cursor::new(&mut gif_buf), ImageFormat::Gif)
            .unwrap();
        let att_gif = upload_operator_attachment(&ws, &conn, &gif_buf, "image/gif", Some("anim.gif")).unwrap();
        assert_eq!(att_gif.mime, "image/png");
        assert_eq!(att_gif.name, "anim.png");
        assert_eq!(att_gif.width, Some(64));

        // 4. Oversized dimension (5000x100) -> proportionally downscaled to 4096x82
        let big_png = make_png_with_text_chunk(5000, 100, "strip-me");
        let att_big = upload_operator_attachment(&ws, &conn, &big_png, "image/png", Some("wide.png")).unwrap();
        assert_eq!(att_big.width, Some(4096));
        assert_eq!(att_big.height, Some(82));
    }

    #[test]
    fn test_upload_dedup_is_immutable_and_enforces_mime_ext_pairing() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        let cfg = "[project]\nname = \"test\"\nmaster = \"agy\"\n";
        let ws = Workspace {
            repo_root: root.clone(),
            config_path: root.join("peerswarm.toml"),
            config: toml::from_str(cfg).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: root.join("peerswarm.state"),
            work_dir: root.join("peerswarm.state/work"),
            db_path: root.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: root.join("peerswarm.state/caches"),
            data_dir: root.join("peerswarm.state/work/data"),
            peers_dir: root.join("peerswarm.state/peers"),
            sessions_path: root.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: root.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();

        // 1. Immutable metadata on content dedup (Review #85 I1)
        let png_bytes = make_png_with_text_chunk(64, 64, "dedup-test");
        let first = upload_operator_attachment(
            &ws,
            &conn,
            &png_bytes,
            "image/png",
            Some("before-fix.png"),
        )
        .unwrap();
        let second = upload_operator_attachment(
            &ws,
            &conn,
            &png_bytes,
            "image/png",
            Some("after-fix.png"),
        )
        .unwrap();
        assert_ne!(first.id, second.id, "deduped uploads must get distinct immutable IDs");
        assert_eq!(first.sha256, second.sha256);
        assert_eq!(first.path, second.path, "disk bytes remain content-addressed");
        assert_eq!(first.name, "before-fix.png");
        assert_eq!(second.name, "after-fix.png");
        assert_eq!(
            get_operator_attachment(&conn, first.id).unwrap().unwrap().name,
            "before-fix.png",
            "earlier upload's display name must never be overwritten"
        );
        assert_eq!(
            get_operator_attachment(&conn, second.id).unwrap().unwrap().name,
            "after-fix.png"
        );

        // 2. Consistent extension/MIME pairing across all categories (Review #85 I2)
        let pdf_bytes = b"%PDF-1.4\n%%EOF\n";
        let zip_bytes = b"PK\x03\x04\x14\x00dummyzip";
        let gz_bytes = b"\x1f\x8b\x08\x00dummygz";
        let txt_bytes = b"hello world\n";

        // Matching pairs succeed (and normalize extensionless / converted names cleanly)
        assert_eq!(
            upload_operator_attachment(&ws, &conn, &png_bytes, "image/png", Some("screenshot"))
                .unwrap()
                .name,
            "screenshot.png"
        );
        assert_eq!(
            upload_operator_attachment(&ws, &conn, pdf_bytes, "application/pdf", Some("spec.pdf"))
                .unwrap()
                .name,
            "spec.pdf"
        );
        assert_eq!(
            upload_operator_attachment(&ws, &conn, zip_bytes, "application/zip", Some("logs.zip"))
                .unwrap()
                .name,
            "logs.zip"
        );
        assert_eq!(
            upload_operator_attachment(
                &ws,
                &conn,
                gz_bytes,
                "application/gzip",
                Some("bundle.tar.gz")
            )
            .unwrap()
            .name,
            "bundle.tar.gz"
        );
        assert_eq!(
            upload_operator_attachment(&ws, &conn, txt_bytes, "text/plain", Some("notes.log"))
                .unwrap()
                .name,
            "notes.log"
        );

        // Cross-category / disallowed extension mismatches MUST fail with 415
        for (bytes, ct, fname) in [
            (png_bytes.as_slice(), "image/png", "foo.exe"),
            (png_bytes.as_slice(), "image/png", "foo.svg"),
            (png_bytes.as_slice(), "image/png", "foo.pdf"),
            (png_bytes.as_slice(), "image/png", "foo.txt"),
            (pdf_bytes.as_slice(), "application/pdf", "foo.png"),
            (pdf_bytes.as_slice(), "application/pdf", "foo.exe"),
            (zip_bytes.as_slice(), "application/zip", "foo.txt"),
            (zip_bytes.as_slice(), "application/zip", "foo.tar.gz"),
            (gz_bytes.as_slice(), "application/gzip", "foo.zip"),
            (gz_bytes.as_slice(), "application/gzip", "foo.exe"),
            (txt_bytes.as_slice(), "text/plain", "foo.png"),
            (txt_bytes.as_slice(), "text/plain", "foo.pdf"),
            (txt_bytes.as_slice(), "text/plain", "foo.exe"),
        ] {
            let err = upload_operator_attachment(&ws, &conn, bytes, ct, Some(fname))
                .expect_err(&format!("expected 415 for {ct} + {fname}"));
            assert_eq!(
                err.status, 415,
                "expected 415 for {ct} + {fname}, got {}: {}",
                err.status, err.message
            );
        }

        // Disposition filename normalization
        assert_eq!(
            ascii_safe_disposition_filename("photo.webp", "image", "jpg"),
            "photo.jpg"
        );
        assert_eq!(
            ascii_safe_disposition_filename("anim.gif", "image", "png"),
            "anim.png"
        );
        assert_eq!(
            ascii_safe_disposition_filename("my report", "pdf", "pdf"),
            "my_report.pdf"
        );
    }
}
