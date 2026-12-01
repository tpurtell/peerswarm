use crate::config::Workspace;
use crate::db::{append_swarm_log, delete_meta, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::models::{now_iso, AccountRecord, GpuSnapshotRecord, SubagentRecord};
use crate::tmux::{self, PaneProcess};
use anyhow::{bail, Result};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, FixedOffset, Local, NaiveDate, NaiveTime, TimeZone, Utc};
use regex::Regex;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Default, PartialEq)]
pub struct ParsedUsage {
    pub five_hour_remaining_pct: Option<f64>,
    pub five_hour_resets_at: Option<String>,
    pub weekly_remaining_pct: Option<f64>,
    pub weekly_resets_at: Option<String>,
    pub secondary_pool_remaining_pct: Option<f64>,
    pub credits_balance: Option<f64>,
    pub account_label: Option<String>,
    pub exhausted: bool,
    pub source: String,
    pub raw_note: Option<String>,
    /// When a live screen showed these percentages. `None` means not known. Never the save or import time.
    #[serde(skip)]
    pub observed_at: Option<DateTime<Utc>>,
    /// The same for `credits_balance`. No current source can prove it, so they all leave it `None`.
    #[serde(skip)]
    pub credits_observed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountBudgetView {
    pub peer_id: String,
    pub account_id: String,
    pub plan_usd: f64,
    pub is_active: bool,
    pub five_hour_remaining_pct: Option<f64>,
    pub five_hour_resets_at: Option<String>,
    pub weekly_remaining_pct: Option<f64>,
    pub weekly_resets_at: Option<String>,
    pub ideal_weekly_remaining_pct: Option<f64>,
    pub pace_delta_pct: Option<f64>,
    pub secondary_pool_remaining_pct: Option<f64>,
    pub credits_balance: Option<f64>,
    pub consuming_credits: bool,
    pub budget_state: String,
    pub exhausted: bool,
    pub exhausted_at: Option<String>,
    pub last_checked_at: Option<String>,
    /// When a screen showed exactly this value. `None` means not known: never use another time instead.
    pub weekly_observed_at: Option<String>,
    pub five_hour_observed_at: Option<String>,
    pub credits_observed_at: Option<String>,
    pub source: Option<String>,
    pub tokens_1h: i64,
    pub tokens_24h: i64,
    pub tokens_7d: i64,
    pub subagent_tokens_24h: i64,
    pub empirical_tokens_per_pct: Option<f64>,
    pub est_hours_left: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorNoticeRecord {
    pub id: i64,
    pub kind: String,
    pub severity: String,
    pub peer_id: String,
    pub vendor: String,
    pub account: String,
    pub transition: String,
    pub old_state: String,
    pub new_state: String,
    pub title: String,
    pub body: String,
    pub url: String,
    pub details: serde_json::Value,
    pub created_at: String,
    pub read_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PeerBudgetSummary {
    pub peer_id: String,
    pub vendor: String,
    pub cli: String,
    pub model: String,
    pub active_account_id: String,
    pub total_plan_usd: f64,
    pub aggregate_remaining_pct: Option<f64>,
    pub routing_status: String,
    pub routing_weight: f64,
    pub execution_bias: crate::schedule::BudgetExecutionBias,
    pub standby_accounts_ready: usize,
    pub routing_reason: String,
    pub tokens_1h: i64,
    pub tokens_24h: i64,
    pub tokens_7d: i64,
    pub accounts: Vec<AccountBudgetView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClusterUtilization {
    pub gpus: Vec<GpuSnapshotRecord>,
    pub gpu_avg_util_pct: Option<f64>,
    pub gpu_1h_avg_util_pct: Option<f64>,
    pub gpu_feed_status: String,
    pub active_wip_items: usize,
    pub active_wip_by_peer: BTreeMap<String, usize>,
    pub pending_merges: usize,
    pub oldest_pending_merge_mins: Option<i64>,
    pub rebase_risk: String,
    pub busy_hw_resources: usize,
    pub total_hw_resources: usize,
    pub queued_hw_tickets: usize,
    pub oldest_queued_hw_mins: Option<i64>,
    pub hw_queue_pressure: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BudgetReport {
    pub generated_at: String,
    pub usage_probe_interval_secs: u64,
    pub total_monthly_usd: f64,
    pub peers: Vec<PeerBudgetSummary>,
    pub cluster: ClusterUtilization,
    pub recommendations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct TokenSyncStats {
    pub files_scanned: usize,
    pub deltas_recorded: usize,
    pub total_new_tokens: i64,
    pub codex_rate_limits_updated: usize,
}

/// The real time between automatic usage checks, for the server's timer and the API.
pub fn usage_probe_interval_secs(ws: &Workspace) -> u64 {
    ws.config.dashboard.usage_probe_interval_secs.max(60)
}

/// Parse Google Antigravity `agy /usage` output.
/// Reports REMAINING percentages for GEMINI MODELS and CLAUDE AND GPT MODELS.
pub fn parse_agy_usage(raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let text = tmux::strip_ansi(raw);
    if !text.contains("Limit Remaining") && !text.contains("Models & Quota") {
        return None;
    }

    let mut out = ParsedUsage {
        source: "usage_cmd".to_string(),
        observed_at: Some(now),
        ..Default::default()
    };

    static ACC_RE: OnceLock<Regex> = OnceLock::new();
    let acc_re = ACC_RE.get_or_init(|| Regex::new(r"(?im)^\s*Account:\s*(\S+)").unwrap());
    if let Some(c) = acc_re.captures(&text) {
        out.account_label = Some(c[1].to_string());
    }

    // Both groups have the same limit names. Without its heading, a limit's group isn't known, so it is never guessed.
    let gemini = agy_group(&text, "GEMINI MODELS")?;
    if let Some((pct, reset)) = extract_agy_block(&gemini, "Weekly Limit Remaining", now) {
        out.weekly_remaining_pct = Some(pct);
        out.weekly_resets_at = reset;
    }
    if let Some((pct, reset)) = extract_agy_block(&gemini, "Five Hour Limit Remaining", now) {
        out.five_hour_remaining_pct = Some(pct);
        out.five_hour_resets_at = reset;
    }
    if let Some(other) = agy_group(&text, "CLAUDE AND GPT MODELS") {
        out.secondary_pool_remaining_pct = extract_agy_block(&other, "Weekly Limit Remaining", now).map(|(pct, _)| pct);
    }

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

/// What comes after a heading: the rest of its line and up to 4 more lines, but never past the next heading. A heading
/// with no value must not use another section's value.
fn lines_under(after_heading: &str, is_heading: fn(&str) -> bool) -> String {
    let mut lines = after_heading.lines();
    let same_line = lines.next().unwrap_or_default();
    std::iter::once(same_line).chain(lines.take(4).take_while(|l| !is_heading(l))).collect::<Vec<_>>().join("\n")
}

/// The trimmed rows of one group on agy's usage screen: from its heading, alone on its row, to the next group's heading.
fn agy_group<'a>(text: &'a str, name: &str) -> Option<Vec<&'a str>> {
    let rows: Vec<&str> = text.lines().map(str::trim).collect();
    let heading = rows.iter().position(|row| *row == name)?;
    let next_group = |row: &&&str| !(**row == "MODEL CREDITS" || row.ends_with(" MODELS") && !row.contains(char::is_lowercase));
    Some(rows[heading + 1..].iter().take_while(next_group).copied().collect())
}

/// One limit, up to the next limit's heading. Its first row with text must be its own bar and percentage:
///   [░░░░░░░░░░] 0.00%
///   Refreshes in 1d 3h 22m
/// A limit can have a message there instead, such as "Disabled: ...". A percentage in a message is never a value.
fn extract_agy_block(group: &[&str], header: &str, now: DateTime<Utc>) -> Option<(f64, Option<String>)> {
    let heading = group.iter().position(|row| *row == header)?;
    let mut rows = group[heading + 1..].iter().take(4)
        .take_while(|row| !row.ends_with("Limit Remaining")).filter(|row| !row.is_empty());

    static VALUE_RE: OnceLock<Regex> = OnceLock::new();
    let value_re = VALUE_RE.get_or_init(|| Regex::new(r"^\[[^\w\[\]]+\]\s*(\d+(?:\.\d+)?)\s*%$").unwrap());
    let pct = value_re.captures(rows.next()?)?[1].parse::<f64>().ok()?.clamp(0.0, 100.0);

    static REF_RE: OnceLock<Regex> = OnceLock::new();
    let ref_re = REF_RE.get_or_init(|| Regex::new(r"(?i)^Refreshes\s+in\s+(.+)$").unwrap());
    let reset = rows.find_map(|row| ref_re.captures(row)).and_then(|c| parse_relative_duration(&c[1], now));

    Some((pct, reset))
}

/// Parse Anthropic Claude Code `claude /usage` output.
/// Reports USED percentages (e.g. `41% used`), which we invert to remaining %.
pub fn parse_claude_usage(raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let text = tmux::strip_ansi(raw);
    if !text.contains("Current week") && !text.contains("Current session") {
        return None;
    }

    let mut out = ParsedUsage {
        source: "usage_cmd".to_string(),
        observed_at: Some(now),
        ..Default::default()
    };

    if let Some((rem, reset)) = extract_claude_section(&text, "Current session", now) {
        out.five_hour_remaining_pct = Some(rem);
        out.five_hour_resets_at = reset;
    }
    // Without "(all models)", only a plain "Current week" is the weekly quota, never one model's.
    let plain_week = || {
        let (idx, heading) = text.match_indices("Current week")
            .find(|(i, h)| !text[i + h.len()..].trim_start_matches([' ', '\t']).starts_with('('))?;
        claude_section_at(&text[idx + heading.len()..], now)
    };
    if let Some((rem, reset)) = extract_claude_section(&text, "Current week (all models)", now).or_else(plain_week) {
        out.weekly_remaining_pct = Some(rem);
        out.weekly_resets_at = reset;
    }
    for sub in [
        "Current week (Fable)",
        "Current week (Opus)",
        "Current week (Sonnet)",
    ] {
        if let Some((rem, _)) = extract_claude_section(&text, sub, now) {
            out.secondary_pool_remaining_pct = Some(rem);
            break;
        }
    }

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

fn extract_claude_section(
    text: &str,
    header: &str,
    now: DateTime<Utc>,
) -> Option<(f64, Option<String>)> {
    let idx = text.find(header)?;
    claude_section_at(&text[idx + header.len()..], now)
}

fn claude_section_at(after_heading: &str, now: DateTime<Utc>) -> Option<(f64, Option<String>)> {
    let window = lines_under(after_heading, |l| {
        ["Current session", "Current week", "Extra usage"].iter().any(|h| l.trim_start().starts_with(h))
    });

    static PCT_RE: OnceLock<Regex> = OnceLock::new();
    let pct_re = PCT_RE.get_or_init(|| {
        Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*%\s*(used|left|remaining)").unwrap()
    });
    let caps = pct_re.captures(&window)?;
    let val = caps[1].parse::<f64>().ok()?;
    let rem = if caps[2].eq_ignore_ascii_case("used") {
        (100.0 - val).clamp(0.0, 100.0)
    } else {
        val.clamp(0.0, 100.0)
    };

    static RESET_RE: OnceLock<Regex> = OnceLock::new();
    let reset_re = RESET_RE.get_or_init(|| Regex::new(r"(?i)Resets\s+([^\n]+)").unwrap());
    let reset = reset_re
        .captures(&window)
        .and_then(|c| parse_reset_time(c[1].trim(), now));

    Some((rem, reset))
}

/// Parse OpenAI Codex `/status` or status-bar output.
/// Both report `% left` (remaining).
///
/// `/status` gives no reading time. Its "limits may be stale" warning is its last line, and one look at a card that
/// is still being drawn can miss it. Its credits can be rounded.
pub fn parse_codex_usage(raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let text = tmux::strip_ansi(raw);
    let mut out = ParsedUsage {
        source: "usage_cmd".to_string(),
        ..Default::default()
    };

    static ACC_RE: OnceLock<Regex> = OnceLock::new();
    let acc_re = ACC_RE.get_or_init(|| Regex::new(r"(?im)^\s*Account:\s*([^\n]+)").unwrap());
    if let Some(c) = acc_re.captures(&text) {
        out.account_label = Some(c[1].trim().to_string());
    }

    // The plan's own rows come first. Then one model's limits can follow: a "<model> limit:" heading with the same row
    // names under it, or one "<model> Weekly limit:" row. So stop at that heading, and match names only at a row's start.
    static EMPTY_LIMIT_RE: OnceLock<Regex> = OnceLock::new();
    let empty_limit_re = EMPTY_LIMIT_RE.get_or_init(|| Regex::new(r"(?im)^[^\w\n]*(\w[^:\n]*?)[ \t]+limit:[^\w\n]*$").unwrap());
    let plan_names = ["5h", "5-hour", "five-hour", "five hour", "session", "daily", "weekly", "monthly", "annual", "usage", "secondary usage", "monthly credit"];
    let model_heading = empty_limit_re.captures_iter(&text)
        .find(|c| !plan_names.contains(&c[1].to_ascii_lowercase().as_str()))
        .and_then(|c| c.get(0)).map_or(text.len(), |m| m.start());
    let plan = &text[..model_heading];

    static WEEKLY_RE: OnceLock<Regex> = OnceLock::new();
    let weekly_re = WEEKLY_RE.get_or_init(|| {
        Regex::new(r"(?im)^[^\w\n]*Weekly\s+limit:[^\n]*?(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)(?:[^\n]*?\(resets\s+([^)]+)\))?").unwrap()
    });
    if let Some(c) = weekly_re.captures(plan) {
        let v = c[1].parse::<f64>().ok()?;
        let rem = if c[2].eq_ignore_ascii_case("used") {
            (100.0 - v).clamp(0.0, 100.0)
        } else {
            v.clamp(0.0, 100.0)
        };
        out.weekly_remaining_pct = Some(rem);
        if let Some(rm) = c.get(3) {
            out.weekly_resets_at = parse_reset_time(rm.as_str().trim(), now);
        }
    }

    static FIVEH_RE: OnceLock<Regex> = OnceLock::new();
    let fiveh_re = FIVEH_RE.get_or_init(|| {
        Regex::new(r"(?im)^[^\w\n]*(?:5h|5-hour|five[- ]hour|session)\s+limit:[^\n]*?(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)(?:[^\n]*?\(resets\s+([^)]+)\))?").unwrap()
    });
    if let Some(c) = fiveh_re.captures(plan) {
        if let Ok(v) = c[1].parse::<f64>() {
            let rem = if c[2].eq_ignore_ascii_case("used") {
                (100.0 - v).clamp(0.0, 100.0)
            } else {
                v.clamp(0.0, 100.0)
            };
            out.five_hour_remaining_pct = Some(rem);
            if let Some(rm) = c.get(3) {
                out.five_hour_resets_at = parse_reset_time(rm.as_str().trim(), now);
            }
        }
    }

    static CREDITS_RE: OnceLock<Regex> = OnceLock::new();
    let credits_re = CREDITS_RE
        .get_or_init(|| Regex::new(r"(?i)Credits:\s*([\d,]+(?:\.\d+)?)").unwrap());
    if let Some(c) = credits_re.captures(&text) {
        let num = c[1].replace(',', "");
        out.credits_balance = num.parse::<f64>().ok();
    }

    // Fallback: Codex bottom status bar (`weekly 88% left`)
    if out.weekly_remaining_pct.is_none() {
        if let Some(bar) = parse_status_bar_usage("codex", &text, now) {
            return Some(bar);
        }
    }

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

/// Passive zero-keystroke scrape of bottom status lines (works great for Codex `weekly 88% left`).
pub fn parse_status_bar_usage(cli: &str, raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    if cli != "codex" { return None; }
    let text = tmux::strip_ansi(raw);
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.is_empty() {
        return None;
    }
    // Only a recognizable final Codex provider footer is passive evidence.
    // Do not parse arbitrary discussion or old /usage screenshots in prose.
    let last = &lines[lines.len().saturating_sub(4)..];
    let start = last.iter().rposition(|line| line.to_ascii_lowercase().starts_with("gpt-"))?;
    let tail = last[start..].join(" ");
    static FOOTER_RE: OnceLock<Regex> = OnceLock::new();
    if !FOOTER_RE.get_or_init(|| Regex::new(r"(?i)^gpt-[^\n]*?·[^\n]*?\bcontext[ \t]+\d+(?:\.\d+)?%[ \t]+left\b[ \t]*·").unwrap()).is_match(&tail) {
        return None;
    }
    let mut out = ParsedUsage {
        source: "status_bar".to_string(),
        observed_at: Some(now),
        ..Default::default()
    };

    static BAR_WEEKLY_RE: OnceLock<Regex> = OnceLock::new();
    let w_re = BAR_WEEKLY_RE.get_or_init(|| {
        Regex::new(r"(?i)\bweekly\s+(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)").unwrap()
    });
    if let Some(c) = w_re.captures(&tail) {
        if let Ok(v) = c[1].parse::<f64>() {
            let rem = if c[2].eq_ignore_ascii_case("used") {
                (100.0 - v).clamp(0.0, 100.0)
            } else {
                v.clamp(0.0, 100.0)
            };
            out.weekly_remaining_pct = Some(rem);
        }
    }

    static BAR_5H_RE: OnceLock<Regex> = OnceLock::new();
    let f_re = BAR_5H_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:5h|5hr|session)\s+(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)")
            .unwrap()
    });
    if let Some(c) = f_re.captures(&tail) {
        if let Ok(v) = c[1].parse::<f64>() {
            let rem = if c[2].eq_ignore_ascii_case("used") {
                (100.0 - v).clamp(0.0, 100.0)
            } else {
                v.clamp(0.0, 100.0)
            };
            out.five_hour_remaining_pct = Some(rem);
        }
    }

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() { return None; }

    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

/// Parse relative durations like `5d 18h 30m`, `30m`, `2h 15m`.
pub fn parse_relative_duration(s: &str, now: DateTime<Utc>) -> Option<String> {
    static PART_RE: OnceLock<Regex> = OnceLock::new();
    let re = PART_RE.get_or_init(|| Regex::new(r"(?i)(\d+)\s*([dhms])").unwrap());
    let mut total_secs: i64 = 0;
    let mut matched = false;
    for cap in re.captures_iter(s) {
        let n: i64 = cap[1].parse().ok()?;
        let mult = match cap[2].to_ascii_lowercase().as_str() {
            "d" => 86400,
            "h" => 3600,
            "m" => 60,
            "s" => 1,
            _ => 0,
        };
        total_secs += n * mult;
        matched = true;
    }
    if !matched {
        return None;
    }
    let dt = now + ChronoDuration::seconds(total_secs);
    Some(dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// Parse human reset strings from Claude (`Nov 28, 10am (Asia/Taipei)`) or Codex (`3:41 AM on 2 Dec`).
pub fn parse_reset_time(raw: &str, now: DateTime<Utc>) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.to_ascii_lowercase().starts_with("in ") {
        return parse_relative_duration(&trimmed[3..], now);
    }
    if let Some(rel) = parse_relative_duration(trimmed, now) {
        if !trimmed.contains(':') && !trimmed.to_ascii_lowercase().contains("am") && !trimmed.to_ascii_lowercase().contains("pm") {
            return Some(rel);
        }
    }

    // Determine timezone offset (default to host local offset)
    let offset = extract_tz_offset(trimmed).unwrap_or_else(|| *Local::now().offset());
    let now_local = now.with_timezone(&offset);

    // Pattern A: Claude style "Nov 28, 10am (Asia/Taipei)" or "Nov 28, 10:30pm"
    static CLAUDE_DT_RE: OnceLock<Regex> = OnceLock::new();
    let claude_re = CLAUDE_DT_RE.get_or_init(|| {
        Regex::new(r"(?i)\b([A-Za-z]{3,9})\s+(\d{1,2})(?:,\s*|\s+at\s+|\s+)(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b").unwrap()
    });
    if let Some(c) = claude_re.captures(trimmed) {
        if let (Some(month), Ok(day), Ok(hr), Ok(min)) = (
            parse_month(&c[1]),
            c[2].parse::<u32>(),
            c[3].parse::<u32>(),
            c.get(4)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
        ) {
            let hr24 = to_24h(hr, &c[5]);
            return resolve_future_date_time(now_local, offset, month, day, hr24, min);
        }
    }

    // Pattern B: Codex style "3:41 AM on 2 Dec" or "10:00 PM on 28 Nov"
    static CODEX_DT_RE: OnceLock<Regex> = OnceLock::new();
    let codex_re = CODEX_DT_RE.get_or_init(|| {
        Regex::new(r"(?i)(\d{1,2})(?::(\d{2}))?\s*(am|pm)\s+on\s+(\d{1,2})\s+([A-Za-z]{3,9})").unwrap()
    });
    if let Some(c) = codex_re.captures(trimmed) {
        if let (Ok(hr), Ok(min), Ok(day), Some(month)) = (
            c[1].parse::<u32>(),
            c.get(2)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
            c[4].parse::<u32>(),
            parse_month(&c[5]),
        ) {
            let hr24 = to_24h(hr, &c[3]);
            return resolve_future_date_time(now_local, offset, month, day, hr24, min);
        }
    }

    // Pattern C: Time-only today/tomorrow e.g. "10pm (Asia/Taipei)" or "4:30 PM"
    static TIME_ONLY_RE: OnceLock<Regex> = OnceLock::new();
    let time_re =
        TIME_ONLY_RE.get_or_init(|| Regex::new(r"(?i)\b(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b").unwrap());
    if let Some(c) = time_re.captures(trimmed) {
        if let (Ok(hr), Ok(min)) = (
            c[1].parse::<u32>(),
            c.get(2)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
        ) {
            let hr24 = to_24h(hr, &c[3]);
            if let Some(t) = NaiveTime::from_hms_opt(hr24, min, 0) {
                let mut date = now_local.date_naive();
                let mut dt = offset.from_local_datetime(&date.and_time(t)).single()?;
                if dt <= now_local {
                    date = date.succ_opt()?;
                    dt = offset.from_local_datetime(&date.and_time(t)).single()?;
                }
                return Some(
                    dt.with_timezone(&Utc)
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                );
            }
        }
    }

    None
}

fn resolve_future_date_time(
    now_local: DateTime<FixedOffset>,
    offset: FixedOffset,
    month: u32,
    day: u32,
    hr24: u32,
    min: u32,
) -> Option<String> {
    let t = NaiveTime::from_hms_opt(hr24, min, 0)?;
    let mut year = now_local.year();
    let mut date = NaiveDate::from_ymd_opt(year, month, day)?;
    let mut dt = offset.from_local_datetime(&date.and_time(t)).single()?;
    // If more than 24h in the past, assume next year (Dec -> Jan wrap)
    if dt < now_local - ChronoDuration::hours(24) {
        year += 1;
        date = NaiveDate::from_ymd_opt(year, month, day)?;
        dt = offset.from_local_datetime(&date.and_time(t)).single()?;
    }
    Some(
        dt.with_timezone(&Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    )
}

fn to_24h(hr: u32, ampm: &str) -> u32 {
    let is_pm = ampm.eq_ignore_ascii_case("pm");
    match (hr, is_pm) {
        (12, false) => 0,
        (12, true) => 12,
        (h, true) => (h + 12).min(23),
        (h, false) => h.min(23),
    }
}

fn parse_month(s: &str) -> Option<u32> {
    match s.to_ascii_lowercase().get(..3)? {
        "jan" => Some(1),
        "feb" => Some(2),
        "mar" => Some(3),
        "apr" => Some(4),
        "may" => Some(5),
        "jun" => Some(6),
        "jul" => Some(7),
        "aug" => Some(8),
        "sep" => Some(9),
        "oct" => Some(10),
        "nov" => Some(11),
        "dec" => Some(12),
        _ => None,
    }
}

fn extract_tz_offset(s: &str) -> Option<FixedOffset> {
    let lower = s.to_ascii_lowercase();
    if lower.contains("utc") || lower.contains("gmt") {
        return FixedOffset::east_opt(0);
    }
    if lower.contains("asia/taipei")
        || lower.contains("asia/shanghai")
        || lower.contains("asia/singapore")
        || lower.contains("asia/hong_kong")
    {
        return FixedOffset::east_opt(8 * 3600);
    }
    if lower.contains("asia/tokyo") || lower.contains("asia/seoul") {
        return FixedOffset::east_opt(9 * 3600);
    }
    if lower.contains("america/los_angeles") || lower.contains("pst") {
        return FixedOffset::west_opt(8 * 3600);
    }
    if lower.contains("pdt") {
        return FixedOffset::west_opt(7 * 3600);
    }
    if lower.contains("america/new_york") || lower.contains("est") {
        return FixedOffset::west_opt(5 * 3600);
    }
    if lower.contains("edt") {
        return FixedOffset::west_opt(4 * 3600);
    }
    None
}

/// This reading's own times, after the account and source checks. Never a saved time or the save time.
struct ReadingTimes {
    percent: Option<DateTime<Utc>>,
    credits: Option<DateTime<Utc>>,
}

fn reading_times(conn: &Connection, peer_id: &str, account_id: &str, parsed: &ParsedUsage) -> Result<ReadingTimes> {
    let (active, rows): (bool, i64) = conn.query_row(
        "SELECT COALESCE(MAX(is_active = 1 AND account_id = ?2), 0), COUNT(*) FROM accounts WHERE peer_id = ?1",
        params![peer_id, account_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    // The status bar doesn't say which account it is for, and it is read without the peer input lock.
    let proven = active && (parsed.source != "status_bar" || rows == 1);
    Ok(ReadingTimes {
        percent: parsed.observed_at.filter(|_| proven),
        credits: parsed.credits_observed_at.filter(|_| proven && parsed.credits_balance.is_some_and(f64::is_finite)),
    })
}

/// One `schema_meta` row for each peer, account and value. A JSON list, so no two sets of names give the same key.
fn observed_key(peer_id: &str, account_id: &str, value: &str) -> String {
    format!("usage.observed.v1:{}", serde_json::json!([peer_id, account_id, value]))
}

/// The saved time for exactly this value. An older program can change the value but not this row, so the row also
/// holds the value's exact bits. A missing, invalid or different row gives `None`.
fn observed_time(conn: &Connection, key: &str, value: Option<f64>) -> Option<DateTime<Utc>> {
    let row = get_meta(conn, key)?;
    let (bits, at) = row.split_once(' ')?;
    if bits != format!("{:016x}", value?.to_bits()) { return None; }
    DateTime::parse_from_rfc3339(at).ok().map(|at| at.with_timezone(&Utc))
}

fn observed_iso(at: DateTime<Utc>) -> String { at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) }

/// A peer's accounts, each with the times of its [weekly, 5-hour, credits] values, all from one database snapshot.
/// Otherwise, a save between the two reads could pair a value with another value's row, and lose its time. This only
/// reads: it takes no write lock, and doesn't make a save wait. A caller's own transaction is used if there is one.
fn accounts_with_times(conn: &Connection, peer_id: &str) -> Result<Vec<(AccountRecord, [Option<String>; 3])>> {
    let _snapshot = if conn.is_autocommit() { Some(conn.unchecked_transaction()?) } else { None };
    let accounts = crate::accounts::list_accounts(conn, Some(peer_id))?;
    Ok(accounts.into_iter().map(|a| {
        let times = [("weekly", a.weekly_remaining_pct), ("five_hour", a.five_hour_remaining_pct), ("credits", a.credits_balance)]
            .map(|(name, value)| observed_time(conn, &observed_key(peer_id, &a.account_id, name), value).map(observed_iso));
        (a, times)
    }).collect())
}

/// `before` is the account's value before this reading. The same value keeps the later time. A different value takes
/// this reading's own time, even if it is older, or none. A value that the reading left out changes nothing.
fn save_observed_time(
    conn: &Connection, key: &str, before: Option<f64>, read: Option<f64>, at: Option<DateTime<Utc>>,
) -> Result<()> {
    let Some(read) = read.filter(|v| v.is_finite()) else { return Ok(()); };
    let same = before.is_some_and(|b| b.to_bits() == read.to_bits());
    let kept = if same { observed_time(conn, key, Some(read)) } else { None };
    match at.max(kept) {
        Some(at) => set_meta(conn, key, &format!("{:016x} {}", read.to_bits(), observed_iso(at))),
        None => delete_meta(conn, key),
    }
}

/// Persist a parsed quota snapshot to `accounts` and (throttled) `usage_snapshots`, with its reading times. All of it
/// is saved, or none of it. Inside a caller's transaction, the caller still decides whether to commit. That caller must
/// have taken the write lock before it read anything, as Refresh does: a savepoint does not take it.
pub fn record_usage_snapshot(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    parsed: &ParsedUsage,
) -> Result<()> {
    if conn.is_autocommit() {
        // Take the write lock before reading the old values, so that no other process can change them in between.
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        save_reading(&tx, peer_id, account_id, parsed)?;
        tx.commit()?;
        return Ok(());
    }
    conn.execute_batch("SAVEPOINT usage_reading")?;
    let saved = save_reading(conn, peer_id, account_id, parsed)
        .and_then(|()| Ok(conn.execute_batch("RELEASE SAVEPOINT usage_reading")?));
    if saved.is_err() {
        let _ = conn.execute_batch("ROLLBACK TO SAVEPOINT usage_reading; RELEASE SAVEPOINT usage_reading");
    }
    saved
}

/// The caller holds the transaction or savepoint. Anything that must be saved with a reading goes last.
fn save_reading(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    parsed: &ParsedUsage,
) -> Result<()> {
    let times = reading_times(conn, peer_id, account_id, parsed)?;
    let now = now_iso();
    // Load previous state to preserve fields not present in a partial status-bar read
    let prev: Option<(Option<f64>, Option<f64>, Option<f64>)> = conn
        .query_row(
            "SELECT five_hour_remaining_pct, weekly_remaining_pct, credits_balance
             FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (five_hour_before, weekly_before, credits_before) = prev.unwrap_or_default();

    let eff_weekly = parsed
        .weekly_remaining_pct
        .or(weekly_before);
    let eff_5h = parsed
        .five_hour_remaining_pct
        .or(five_hour_before);
    let is_exhausted = parsed.exhausted
        || eff_weekly.map(|p| p <= 0.5).unwrap_or(false)
        || eff_5h.map(|p| p <= 0.5).unwrap_or(false);

    let exhausted_at: Option<String> = if is_exhausted {
        Some(now.clone())
    } else {
        None
    };

    conn.execute(
        "UPDATE accounts SET
            five_hour_remaining_pct = COALESCE(?1, five_hour_remaining_pct),
            five_hour_resets_at = COALESCE(?2, five_hour_resets_at),
            weekly_remaining_pct = COALESCE(?3, weekly_remaining_pct),
            weekly_resets_at = COALESCE(?4, weekly_resets_at),
            secondary_pool_remaining_pct = COALESCE(?5, secondary_pool_remaining_pct),
            credits_balance = COALESCE(?6, credits_balance),
            exhausted = ?7,
            exhausted_at = CASE WHEN ?7 = 1 THEN COALESCE(exhausted_at, ?8) ELSE NULL END,
            last_checked_at = ?9,
            source = ?10,
            raw_note = COALESCE(?11, raw_note)
         WHERE peer_id = ?12 AND account_id = ?13",
        params![
            parsed.five_hour_remaining_pct,
            parsed.five_hour_resets_at,
            parsed.weekly_remaining_pct,
            parsed.weekly_resets_at,
            parsed.secondary_pool_remaining_pct,
            parsed.credits_balance,
            if is_exhausted { 1 } else { 0 },
            exhausted_at,
            now,
            parsed.source,
            parsed.raw_note.as_deref().or(parsed.account_label.as_deref()),
            peer_id,
            account_id,
        ],
    )?;

    // Append to time-series `usage_snapshots` if values changed or >= 5 minutes elapsed
    let last_snap: Option<(Option<f64>, Option<f64>, String)> = conn
        .query_row(
            "SELECT five_hour_remaining_pct, weekly_remaining_pct, created_at
             FROM usage_snapshots
             WHERE peer_id = ?1 AND account_id = ?2
             ORDER BY id DESC LIMIT 1",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;

    let should_insert = match last_snap {
        None => true,
        Some((prev_5h, prev_w, prev_ts)) => {
            let changed = prev_5h != eff_5h || prev_w != eff_weekly;
            let age_secs = DateTime::parse_from_rfc3339(&prev_ts)
                .ok()
                .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds())
                .unwrap_or(9999);
            changed || age_secs >= 300
        }
    };

    if should_insert {
        conn.execute(
            "INSERT INTO usage_snapshots
                (peer_id, account_id, five_hour_remaining_pct, weekly_remaining_pct,
                 five_hour_resets_at, weekly_resets_at, secondary_pool_remaining_pct,
                 credits_balance, source, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                peer_id,
                account_id,
                eff_5h,
                eff_weekly,
                parsed.five_hour_resets_at,
                parsed.weekly_resets_at,
                parsed.secondary_pool_remaining_pct,
                parsed.credits_balance,
                parsed.source,
                now,
            ],
        )?;
    }

    for (value, before, read, at) in [
        ("weekly", weekly_before, parsed.weekly_remaining_pct, times.percent),
        ("five_hour", five_hour_before, parsed.five_hour_remaining_pct, times.percent),
        ("credits", credits_before, parsed.credits_balance, times.credits),
    ] {
        save_observed_time(conn, &observed_key(peer_id, account_id, value), before, read, at)?;
    }

    Ok(())
}

fn codex_status_blocks(screen: &str) -> Vec<&str> {
    let mut offsets = Vec::new();
    let mut offset = 0;
    for line in screen.split_inclusive('\n') {
        let command = line.trim().trim_start_matches(['❯', '›', '>']).trim();
        if command == "/status" { offsets.push(offset + line.len()); }
        offset += line.len();
    }
    offsets.iter().enumerate().map(|(i, &start)| {
        let end = offsets.get(i + 1).copied().unwrap_or(screen.len());
        &screen[start..end]
    }).collect()
}

fn without_end_blanks<'a, 'b>(mut lines: &'a [&'b str]) -> &'a [&'b str] {
    while let [rest @ .., ""] = lines { lines = rest; }
    lines
}

/// What is above codex's prompt, without the blank lines just above the prompt.
fn codex_transcript(screen: &str) -> Option<Vec<&str>> {
    let mut lines: Vec<&str> = screen.lines().map(str::trim_end).collect();
    let prompt = lines.iter().rposition(|l| l.starts_with('›'))?;
    lines.truncate(prompt);
    while lines.last().is_some_and(|l| l.is_empty()) { lines.pop(); }
    Some(lines)
}

/// codex's `/status` card, if it is the last thing in `lines` (from codex_transcript).
/// From the source of codex 0.172.0 (tui/src/status/card.rs). It has no border:
///   /status                                       (it can be off the top of the screen)
///
///     >_ OpenAI Codex (v0.172.0)
///
///     Visit https://chatgpt.com/settings/usage for up-to-date
///     information on rate limits and credits
///
///     Model:           ...
///     ...
///
///     Context window:  86% left (38K used / 272K)
///     Weekly limit:    [████░░░░░░░░░░░░░░░░] 22% left (resets 3:41 AM on 2 Dec)
///     Credits:         56777 credits
/// Sometimes a blank line and a "Thread usage" part follow. Every value, and
/// every wrapped line, starts in the same column. The card must start at its
/// title or at the top of the screen, and every line must fit this layout. The
/// line before its limits and a line of the part above them must be visible,
/// so no limit can be cut off. Returns the line it starts on (its title, or 0)
/// and its account, limit and credit lines, with wrapped lines joined.
fn codex_status_card(lines: &[&str]) -> Option<(usize, String)> {
    const HEADING: [&str; 4] = ["", "  Visit https://chatgpt.com/settings/usage for up-to-date", "  information on rate limits and credits", ""];
    static RES: OnceLock<[Regex; 4]> = OnceLock::new();
    let [title, first_limit_row, window, credits] = RES.get_or_init(|| [
        r"^  >_ OpenAI Codex \(v[^()\s]+\)$",
        r"^  (?:Context window|Token usage): {2,}",
        r"^\[[█░]{20}\] \d{1,3}% left(?: \(resets [^()]+\))?$",
        r"^(?:\d[\d,]*(?:\.\d+)? credits|Available|Unlimited)$",
    ].map(|r| Regex::new(r).unwrap()));
    let start = lines.iter().rposition(|l| title.is_match(l));
    let body = &lines[start.map_or(0, |at| at + 1)..];
    // Without its title, the top of the screen can be anywhere in the heading or below it.
    let skipped = (0..=HEADING.len()).find(|&n| (n == 0 || start.is_none()) && body.starts_with(&HEADING[n..]))?;
    let parts: Vec<&[&str]> = body[HEADING.len() - skipped..].split(|l| l.is_empty()).collect();
    let limits = parts.iter().position(|part| part.first().is_some_and(|l| first_limit_row.is_match(l)))?;
    if limits == 0 || parts.len() > limits + 2 || parts.get(limits + 1).is_some_and(|p| !p.first().is_some_and(|l| l.starts_with("  Thread usage:"))) {
        return None;
    }
    let column = first_limit_row.find(parts[limits][0])?.end(); // the label is ASCII
    let mut rows: Vec<(usize, &str, String)> = Vec::new();
    for (at, part) in parts.iter().enumerate() {
        if part.is_empty() { return None; }
        for (n, line) in part.iter().enumerate() {
            if !line.starts_with("  ") { return None; }
            if let Some((label, "")) = line.rsplit_once(':') { // a heading for another model's limits
                rows.push((at, label.trim(), String::new()));
                continue;
            }
            let (label, value) = line.split_at_checked(column)?;
            if value.is_empty() || value.starts_with(' ') { return None; }
            if let Some(label) = label.strip_suffix("  ").and_then(|l| l.trim_end().strip_suffix(':')) {
                rows.push((at, label.trim(), value.to_string()));
            } else if !label.trim().is_empty() {
                return None;
            } else if n > 0 {
                let (_, _, whole) = rows.last_mut()?;
                whole.push(' ');
                whole.push_str(value);
            } else if at > 0 || start.is_some() {
                return None; // only the top of the screen can cut off a wrapped value's first line
            }
        }
    }
    let mut text = String::new();
    for (_, label, value) in rows.iter().filter(|r| r.0 < limits && r.1 == "Account") { text += &format!("{label}: {value}\n"); }
    let own = rows.iter().filter(|r| r.0 == limits);
    if own.clone().any(|r| r.1 == "Warning") { return None; } // "limits may be stale": codex has not updated them yet
    for (_, label, value) in own.take_while(|r| !r.2.is_empty()) {
        let complete = match *label {
            "Weekly limit" | "5h limit" => window.is_match(value),
            "Credits" => credits.is_match(value),
            _ => continue,
        };
        if !complete { return None; }
        text += &format!("{label}: {value}\n");
    }
    Some((start.unwrap_or(0), text))
}

/// False only if no codex card line is visible, or something that cannot be
/// part of a card follows the last one. Every card line starts with two spaces.
fn codex_card_may_be_last(lines: &[&str]) -> bool {
    static ROW: OnceLock<Regex> = OnceLock::new();
    let row = ROW.get_or_init(|| Regex::new(r"^ {2,4}[A-Za-z0-9][^:]{0,40}: {2,}\S").unwrap());
    lines.iter().rposition(|l| row.is_match(l))
        .is_some_and(|at| lines[at + 1..].iter().all(|l| l.is_empty() || l.starts_with("  ")))
}

/// The card directly above the empty prompt of an idle codex screen: what is
/// above the prompt, the line the card starts on, and its text. codex marks a
/// screen that is scrolled up, between the card and the prompt, so that is refused.
fn idle_codex_card(current: &str) -> Option<(Vec<&str>, usize, String)> {
    tmux::usage_read_screen("codex", current)?;
    let lines = codex_transcript(current)?;
    let (start, text) = codex_status_card(&lines)?;
    Some((lines, start, text))
}

/// How long after Enter a card that is not proven new can be read.
const CODEX_SETTLED: Duration = Duration::from_secs(3);

/// For a look at least CODEX_SETTLED after Enter, in the same process. The
/// prompt is empty, so codex has taken the command, and the last thing above
/// it is a whole card. A message that quotes a card must not count. So what is
/// visible above the card must be what codex draws there ("/status" and a blank
/// line), or the end of what was there before. That end can be there more than
/// once, because repeated cards look the same.
///
/// KNOWN LIMITS: this does not prove that the card is new. If codex took the
/// command but did not draw or update its card in time, an old card gets a new
/// time. Any card can also show limits that codex had cached. An old message
/// that quotes the same card more than once can count if codex draws nothing.
/// If "/status" is not shown and codex only updates an old card where it is,
/// below a message or a different card, there is no reading.
fn settled_codex_reading(before: &str, current: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let (lines, start, text) = idle_codex_card(current)?;
    let above = &lines[..start];
    let drawn_by_codex = above.is_empty() || above == [""] || above.ends_with(&["/status", ""]);
    let above = without_end_blanks(above);
    let end_of_before = !above.is_empty() && codex_transcript(before)?.ends_with(above);
    if !drawn_by_codex && !end_of_before { return None; }
    parse_codex_usage(&text, now).filter(|p| p.source == "usage_cmd")
}

/// A card whose position proves that it was added after `before`. codex only
/// adds to the end, but it can also change an old card where it is, and a new
/// card can have the same numbers as an old one. So numbers prove nothing here.
/// - If anything is visible above the card, it must be the end of what was
///   there before, and must have been there only once. So the card was added
///   below it.
/// - If the card fills the screen, the last thing before must not have been a
///   card.
/// In any other case, such as a full screen that looks the same or repeats,
/// the card may be old. Then only `settled_codex_reading` can read it.
fn new_codex_card(before: &str, current: &str) -> Option<String> {
    let old = codex_transcript(before)?;
    let (new, start, text) = idle_codex_card(current)?;
    let mut above = without_end_blanks(&new[..start]);
    if let [rest @ .., "/status"] = above { above = without_end_blanks(rest); }
    let added = if above.is_empty() {
        !old.is_empty() && !codex_card_may_be_last(&old)
    } else {
        old.ends_with(above) && old.windows(above.len()).filter(|w| *w == above).count() == 1
    };
    added.then_some(text)
}

fn new_usage_reading(cli: &str, before: &str, current: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    if before == current || tmux::screen_has_approval_modal(current) {
        return None;
    }
    match cli {
        "agy" if usage_overlay("agy", current) && !usage_overlay("agy", before) => parse_agy_usage(current, now),
        "claude" if usage_overlay("claude", current) && !usage_overlay("claude", before) => parse_claude_usage(current, now),
        "codex" => {
            // /status appears as a transcript block. Never reparse an old
            // block still visible while the new command is loading.
            let old = codex_status_blocks(before);
            let new = codex_status_blocks(current);
            // On a 24-row screen the card pushes its command line off the top,
            // and a new one can replace an old one. Then only the card's own
            // layout and position can prove that it is new (item #141).
            let card;
            let block: &str = if new.len() > old.len() { *new.last()? } else { card = new_codex_card(before, current)?; &card };
            // codex has not updated these limits yet. The warning can be wrapped.
            if block.split_whitespace().collect::<Vec<_>>().join(" ").contains("limits may be stale") { return None; }
            parse_codex_usage(block, now).filter(|p| p.source == "usage_cmd")
        }
        _ => None,
    }
}

fn usage_overlay(cli: &str, screen: &str) -> bool {
    // Refuse stale panel text above a new prompt/draft or an approval modal.
    if screen.lines().rev().filter(|l| !l.trim().is_empty()).take(12)
        .any(|l| {
            let trimmed = l.trim_start();
            trimmed.starts_with(['❯', '›', '>']) || trimmed.starts_with('✶')
                || trimmed.starts_with(|c| ('\u{2801}'..='\u{28ff}').contains(&c)) // a spinner: the main task is working
                || l.to_ascii_lowercase().contains("esc to interrupt")
        })
        || tmux::feedback_question_shown(screen)
        || tmux::screen_has_approval_modal(screen) {
        return false;
    }
    match cli {
        "agy" => screen.lines().any(|l| l.trim().ends_with("Models & Quota")),
        "claude" => screen.lines().any(|l| l.contains("Settings") && l.contains("Status") && l.contains("Usage")),
        _ => false,
    }
}


enum UsageCommand {
    Reading(ParsedUsage),
    ScreenChanged,
    NoReading,
}

/// Types the usage command and reads the result. The caller holds the peer
/// input lock and has just checked the screen. `must_be_idle` is false only
/// for a forced check, whose prompt was never proven idle.
fn run_usage_command(
    ws: &Workspace, conn: &Connection, peer_id: &str, cli: &str, pane: &PaneProcess, cmd: &str, before: &str, must_be_idle: bool,
) -> Result<UsageCommand> {
    tmux::send_tmux_line(&pane.id, cmd)?;
    let result = read_and_close_usage(cli, pane, before, must_be_idle);
    if cli == "agy" { // whatever the result: an Escape may have been sent
        let look_again = || { thread::sleep(Duration::from_secs(3)); tmux::capture_pane(&pane.id, 0).ok() };
        if let Some(sign) = tmux::capture_pane(&pane.id, 0).ok().and_then(|after| agy_interruption_sign(before, &after, look_again)) {
            report_agy_interruption(ws, conn, peer_id, sign);
        }
    }
    let idle_again = || tmux::capture_pane(&pane.id, 0).is_ok_and(|s| tmux::usage_read_screen(cli, &s).is_some());
    if !matches!(result, Ok(UsageCommand::Reading(_))) && !idle_again() {
        let message = format!("{peer_id}: after its usage command, its idle prompt did not come back. PeerSwarm pressed nothing more, kept the old reading, and will not check again until the prompt is back. Please look at its terminal. Only if its usage screen is still open, press Escape there once.");
        append_swarm_log(ws, "WARN", "usage-check", &message);
        let _ = log_event(conn, "usage.screen_not_restored", peer_id, &message, None);
    }
    result
}

/// Escape is pressed at most once, and only on the usage screen that this
/// command opened. On any other screen nothing is pressed.
fn read_and_close_usage(cli: &str, pane: &PaneProcess, before: &str, must_be_idle: bool) -> Result<UsageCommand> {
    let typed = std::time::Instant::now(); // Enter has been pressed
    let deadline = typed + Duration::from_secs(7);
    // agy: look more often, to close its screen sooner. Two looks 150 ms apart must match.
    let step = Duration::from_millis(if cli == "agy" { 150 } else { 600 });
    let mut last = None; // codex: two looks in a row must give the same reading, by the same rule
    while std::time::Instant::now() < deadline {
        thread::sleep(step);
        let settled = cli == "codex" && typed.elapsed() >= CODEX_SETTLED;
        let mut captured_at = Utc::now(); // just before the capture that is used, never after it
        // None if the process changed or the pane is in copy mode.
        let ready = if settled { tmux::screen_if_ready_for_keys(pane)? } else { None };
        let same_process = ready.is_some();
        let current = match ready {
            Some(screen) => screen,
            None => {
                captured_at = Utc::now();
                tmux::capture_pane(&pane.id, 0)?
            }
        };
        if tmux::screen_has_approval_modal(&current) { return Ok(UsageCommand::ScreenChanged); }
        let proven = new_usage_reading(cli, before, &current, captured_at);
        if cli == "codex" {
            let look = proven.map(|r| (true, r))
                .or_else(|| if same_process { settled_codex_reading(before, &current, captured_at).map(|r| (false, r)) } else { None });
            match look {
                Some(look) if last.as_ref() == Some(&look) => return Ok(UsageCommand::Reading(look.1)),
                look => last = look,
            }
            continue;
        }
        let Some(reading) = proven else { continue; };
        if cli == "agy" { thread::sleep(step); }
        let confirm = tmux::capture_pane(&pane.id, 0)?;
        if !usage_overlay(cli, &confirm) { return Ok(UsageCommand::ScreenChanged); }
        if confirm != current { continue; } // still drawing: read it again, with no key pressed
        if !tmux::send_escape_to_usage_screen(cli, pane)? { return Ok(UsageCommand::ScreenChanged); }
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(200));
            if tmux::usage_read_screen(cli, &tmux::capture_pane(&pane.id, 0)?).is_some() {
                return Ok(UsageCommand::Reading(reading));
            }
        }
        return Ok(if must_be_idle { UsageCommand::ScreenChanged } else { UsageCommand::Reading(reading) });
    }
    Ok(UsageCommand::NoReading)
}

/// Idle-gated tmux `/usage` (or `/status` for codex) probe for a single peer.
pub fn probe_peer_usage(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    force: bool,
) -> Result<Option<ParsedUsage>> {
    let Some(_input_guard) = tmux::try_peer_input_lock(ws, peer_id)? else {
        return Ok(None);
    };
    probe_peer_usage_locked(ws, conn, peer_id, force)
}

/// agy's documentation says Escape "Closes active panels, halts active
/// streams, or clears empty prompts", but not what it does to helpers. A helper
/// that finishes while the usage screen is open may start agy's main task
/// behind it. The limits below only limit the harm. They do not make it safe:
/// - automatic checks run at most once every 15 minutes, even after a restart;
/// - the usage screen is read and closed as quickly as it can be read reliably;
/// - after any sign that work was interrupted, automatic checks stop for 24
///   hours. It is logged, and the operator is told once.
const AGY_CHECK_SECS: i64 = 15 * 60;
const AGY_STOP_AFTER_SIGN_SECS: i64 = 24 * 3600;
fn agy_check_key(peer_id: &str) -> String { format!("usage.agy_check_at.{peer_id}") }
fn agy_sign_key(peer_id: &str) -> String { format!("usage.interruption_sign_at.{peer_id}") }

fn meta_time_within(conn: &Connection, key: &str, secs: i64) -> bool {
    get_meta(conn, key).as_deref().and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .is_some_and(|at| (0..secs).contains(&(Utc::now() - at.with_timezone(&Utc)).num_seconds()))
}

/// How long Claude's screen must stay the same before a usage check types.
const CLAUDE_STILL: Duration = Duration::from_secs(3);

/// Claude's idle screen does not prove that it is idle. So look again at least
/// CLAUDE_STILL after `main`, the first look that passed. It must pass and match:
/// everything above the prompt whatever it says, the prompt and the footer. Only
/// recognized background-work text may change. Work that shows nothing, and
/// changes nothing in that time, is not seen. The other CLIs do not wait.
fn still_the_same_later(cli: &str, pane: &PaneProcess, main: &str) -> Result<bool> {
    if cli != "claude" { return Ok(true); }
    thread::sleep(CLAUDE_STILL);
    Ok(tmux::usage_read_screen(cli, &tmux::capture_pane(&pane.id, 0)?).as_deref() == Some(main))
}

/// A last look slower than this is too old to act on.
const LAST_LOOK_LIMIT: Duration = Duration::from_millis(1000);

/// The very last look before typing: one tmux call reads the screen and checks
/// the pane and process. Nothing may come between this and the first key: no
/// database, lock, sleep or other command. Do those before it. Returns the
/// screen, or None to type nothing. What is left is the time tmux takes to send
/// the key, the 256 ms between the command and its Enter in `send_tmux_line`,
/// and the time the CLI takes to read them. This cannot rule out a change then.
fn last_look(cli: &str, pane: &PaneProcess, main: &str) -> Result<Option<String>> {
    let started = std::time::Instant::now();
    let Some(last) = tmux::screen_if_ready_for_keys(pane)? else { return Ok(None); };
    let same = tmux::usage_read_screen(cli, &last).as_deref() == Some(main);
    Ok((same && started.elapsed() <= LAST_LOOK_LIMIT).then_some(last))
}

/// Saves an attempt's time, and returns what is needed to undo it.
fn save_attempt_time(conn: &Connection, key: String) -> Result<(String, String, Option<String>)> {
    let (previous, mine) = (get_meta(conn, &key), Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true));
    set_meta(conn, &key, &mine)?;
    Ok((key, mine, previous))
}

/// Nothing was typed, so put back the earlier time, but only if the saved time
/// is still this attempt's. A newer attempt's time always stays. If the process
/// stops before this, the saved time stays, and Refresh may wait up to 30 s.
fn undo_attempt_time(conn: &Connection, (key, mine, previous): &(String, String, Option<String>)) -> Result<()> {
    match previous {
        Some(previous) => conn.execute("UPDATE schema_meta SET value=?3 WHERE key=?1 AND value=?2", params![key, mine, previous])?,
        None => conn.execute("DELETE FROM schema_meta WHERE key=?1 AND value=?2", params![key, mine])?,
    };
    Ok(())
}

/// The health states in which a usage check may look at the screen. The screen
/// itself must still pass `tmux::usage_read_screen`. agy counts as busy while
/// it shows a background command, so busy is allowed only if this same screen
/// is what makes it busy. If the screen then passes, only that row was.
fn usage_read_status_ok(cli: &str, status: &str, screen: &str) -> bool {
    matches!(status, "idle" | "waiting" | "quota_exhausted")
        || (cli == "agy" && status == "busy" && tmux::classify_screen(cli, screen).0 == "busy")
}

/// Signs that agy's work was interrupted while its usage screen was open. This
/// is only for telling people. It never decides what is typed.
fn agy_interruption_sign(before: &str, after: &str, look_again: impl FnOnce() -> Option<String>) -> Option<&'static str> {
    static WORDS: OnceLock<Regex> = OnceLock::new();
    let words = WORDS.get_or_init(|| Regex::new(r"(?i)\b(?:interrupted|cancell?ed|aborted)\b").unwrap());
    if after.lines().any(|l| words.is_match(l) && !before.lines().any(|b| b == l)) {
        return Some("new text on its screen says that something was interrupted or cancelled");
    }
    let helpers = |s: &str| s.lines().filter(|l| l.trim_start().starts_with("● Agent(")).count();
    if helpers(after) < helpers(before) {
        // A finished helper normally starts the main task. Still idle a little later is a sign.
        let later = look_again()?;
        if tmux::usage_read_screen("agy", &later).is_some() {
            return Some("a helper finished while its usage screen was open, but its main task did not start");
        }
    }
    None
}

fn report_agy_interruption(ws: &Workspace, conn: &Connection, peer_id: &str, sign: &str) {
    let already_told = meta_time_within(conn, &agy_sign_key(peer_id), AGY_STOP_AFTER_SIGN_SECS);
    let message = format!("{peer_id} may have been interrupted by a usage check: {sign}. PeerSwarm pressed nothing more and did not try to wake it. Its automatic usage checks are off for 24 hours. Please check that it is still working.");
    append_swarm_log(ws, "WARN", "usage-check", &message);
    let _ = log_event(conn, "usage.possible_interruption", peer_id, &message, None);
    if already_told { return; }
    let _ = set_meta(conn, &agy_sign_key(peer_id), &now_iso());
    let _ = mail::send_mail(ws, conn, SendMailInput {
        from_peer: peer_id, to_target: "operator", subject: "A usage check may have interrupted work",
        body: &message, kind: "chat", priority: "high", item_id: None,
        tier_hint: None, thread_id: None, artifact_path: None, allow_nudge: true,
    });
}

/// Caller holds the peer input lock (also used by explicit CLI rechecks).
pub(crate) fn probe_peer_usage_locked(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    force: bool,
) -> Result<Option<ParsedUsage>> {
    let peer_cfg = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{peer_id}'"))?;
    let health = tmux::probe_peer_health(ws, conn, peer_id)?;
    if !health.pane_alive {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;

    // First try passive status-bar scrape (zero keystrokes)
    let captured_at = Utc::now(); // just before the capture, never after it
    let initial_screen = tmux::capture_pane(&health.tmux_target, 0).unwrap_or_default();
    if let Some(bar) = parse_status_bar_usage(&peer_cfg.cli, &initial_screen, captured_at) {
        record_usage_snapshot(conn, peer_id, &account_id, &bar)?;
    }

    // Only drive `/usage` / `/status` when peer is idle, quota_exhausted, or `waiting`
    // (background `peerswarm wait` running while TUI prompt itself is idle), unless forced.
    // Never stomp on a busy, trust-prompt, or Codex read-only subagent view pane.
    if peer_cfg.cli == "codex" && !force && tmux::is_codex_subagent_view(&initial_screen) {
        return Ok(None);
    }
    let main = tmux::usage_read_screen(&peer_cfg.cli, &initial_screen);
    if !force && (!usage_read_status_ok(&peer_cfg.cli, &health.status, &initial_screen) || main.is_none()) {
        return Ok(None);
    }
    if peer_cfg.cli == "codex" && force && !tmux::ensure_codex_main_view(&health.tmux_target) {
        return Ok(None);
    }

    let cmd = match peer_cfg.cli.as_str() {
        "codex" => "/status",
        "agy" | "claude" => "/usage",
        _ => return Ok(None),
    };

    // Copy mode, a dead pane or a different process: type nothing (a forced check too).
    let Some(pane) = tmux::pane_ready_for_keys(&health.tmux_target) else { return Ok(None); };
    if health.pane_pid != Some(pane.pid) { return Ok(None); }
    let mut agy_attempt = None;
    if peer_cfg.cli == "agy" { // with or without a helper in sight: agy can hide its rows
        if !force && (meta_time_within(conn, &agy_check_key(peer_id), AGY_CHECK_SECS)
            || meta_time_within(conn, &agy_sign_key(peer_id), AGY_STOP_AFTER_SIGN_SECS)) {
            return Ok(None);
        }
        agy_attempt = Some(save_attempt_time(conn, agy_check_key(peer_id))?);
    }
    let before = match &main {
        Some(main) if !force => {
            if !still_the_same_later(&peer_cfg.cli, &pane, main)? { return Ok(None); }
            let Some(before) = last_look(&peer_cfg.cli, &pane, main)? else {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            };
            before
        }
        _ => tmux::capture_pane(&pane.id, 0)?, // forced: not proven idle, as before
    };
    let parsed = match run_usage_command(ws, conn, peer_id, &peer_cfg.cli, &pane, cmd, &before, !force)? {
        UsageCommand::Reading(reading) => Some(reading),
        UsageCommand::ScreenChanged | UsageCommand::NoReading => None,
    };
    if let Some(ref p) = parsed {
        if crate::accounts::active_account_id(conn, peer_id)? != account_id { return Ok(None); }
        record_usage_snapshot(conn, peer_id, &account_id, p)?;
        let _ = log_event(
            conn,
            "usage.probe",
            peer_id,
            &format!(
                "Usage probe {}[{}]: weekly={} 5h={}",
                peer_id,
                account_id,
                fmt_opt_pct(p.weekly_remaining_pct),
                fmt_opt_pct(p.five_hour_remaining_pct)
            ),
            Some(&serde_json::json!({
                "peer_id": peer_id,
                "account_id": account_id,
                "weekly_remaining_pct": p.weekly_remaining_pct,
                "five_hour_remaining_pct": p.five_hour_remaining_pct,
                "weekly_resets_at": p.weekly_resets_at,
                "source": p.source,
            })),
        );
    }

    Ok(parsed)
}

/// An explicit dashboard refresh is not a forced account recheck: it must not
/// discard exhaustion/usage evidence, switch accounts or type into a draft.
#[derive(Debug)]
pub enum BudgetRefreshOutcome {
    Refreshed { account_id: String, observed_at: String, reading: ParsedUsage, exhausted: bool },
    UnknownPeer,
    Unsupported,
    Unavailable,
    Busy,
    AlreadyRunning,
    ScreenChanged,
    RateLimited { retry_after_secs: i64 },
    NoReading,
}

/// Operator-only, idle-gated live read, with a cross-process input lease and
/// a 30s minimum interval per peer between actual command attempts. No
/// provider model prompt is sent; only the CLI's local usage/status command.
pub fn refresh_peer_budget(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<BudgetRefreshOutcome> {
    use BudgetRefreshOutcome::*;
    let Some(peer) = ws.config.peers.get(peer_id) else { return Ok(UnknownPeer); };
    let cmd = match peer.cli.as_str() {
        "agy" | "claude" => "/usage",
        "codex" => "/status",
        _ => return Ok(Unsupported),
    };
    let Some(_input_guard) = tmux::try_peer_input_lock(ws, peer_id)? else { return Ok(AlreadyRunning); };
    let health = tmux::probe_peer_health(ws, conn, peer_id)?;
    if !health.pane_alive { return Ok(Unavailable); }
    // Visible screen only: never treat old scrollback /usage as a new reading.
    let before = tmux::capture_pane(&health.tmux_target, 0)?;
    if !usage_read_status_ok(&peer.cli, &health.status, &before) { return Ok(Busy); }
    let Some(main) = tmux::usage_read_screen(&peer.cli, &before) else { return Ok(Busy); };
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    let cooldown_key = format!("budget.refresh.{peer_id}");
    if let Some(last) = get_meta(conn, &cooldown_key).as_deref().and_then(|s| DateTime::parse_from_rfc3339(s).ok()) {
        let remaining = 30 - (Utc::now() - last.with_timezone(&Utc)).num_seconds();
        if remaining > 0 { return Ok(RateLimited { retry_after_secs: remaining.min(30) }); }
    }
    // Confirm the prompt just before the command; a human can still type
    // directly in tmux, so do not try to cancel/edit unfamiliar screens.
    let Some(pane) = tmux::pane_ready_for_keys(&health.tmux_target) else { return Ok(Busy); };
    if health.pane_pid != Some(pane.pid) { return Ok(ScreenChanged); }
    if !still_the_same_later(&peer.cli, &pane, &main)? { return Ok(ScreenChanged); }
    let mut attempts = vec![save_attempt_time(conn, cooldown_key)?];
    if peer.cli == "agy" { attempts.push(save_attempt_time(conn, agy_check_key(peer_id))?); }
    let Some(before) = last_look(&peer.cli, &pane, &main)? else {
        for attempt in &attempts { undo_attempt_time(conn, attempt)?; }
        return Ok(ScreenChanged);
    };
    let reading = match run_usage_command(ws, conn, peer_id, &peer.cli, &pane, cmd, &before, true)? {
        UsageCommand::Reading(reading) => reading,
        UsageCommand::ScreenChanged => return Ok(ScreenChanged),
        UsageCommand::NoReading => return Ok(NoReading),
    };
    // Take the write lock first. A transaction that reads before it writes does
    // not wait for another writer: it fails at once, and the reading is lost.
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id { return Ok(NoReading); }
    record_usage_snapshot(&tx, peer_id, &account_id, &reading)?;
    let (observed_at, exhausted): (String, bool) = tx.query_row(
        "SELECT last_checked_at, exhausted FROM accounts WHERE peer_id=?1 AND account_id=?2",
        params![peer_id, account_id], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)),
    )?;
    log_event(&tx, "usage.refresh", "operator", &format!("Refreshed usage for {peer_id}[{account_id}]"), None)?;
    tx.commit()?;
    Ok(Refreshed { account_id, observed_at, reading, exhausted })
}

/// Incrementally tail local CLI session JSONL files for all configured peers.
/// Uses byte-offset cursors in `token_cursors` so each poll takes <5ms with zero CLI interruption.
pub fn sync_token_usage(ws: &Workspace, conn: &Connection) -> Result<TokenSyncStats> {
    let mut stats = TokenSyncStats::default();
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let repo_str = ws.repo_root.display().to_string();

    for (peer_id, peer_cfg) in &ws.config.peers {
        let account_id = crate::accounts::active_account_id(conn, peer_id)?;
        let session_id: Option<String> = conn
            .query_row(
                "SELECT session_id FROM peers WHERE id = ?1",
                params![peer_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();

        match peer_cfg.cli.as_str() {
            "claude" => {
                let files = discover_claude_jsonl_files(&home, ws, peer_id, session_id.as_deref());
                for (path, is_subagent) in files {
                    stats.files_scanned += 1;
                    let (n, toks) =
                        tail_claude_jsonl(conn, peer_id, &account_id, &path, is_subagent)?;
                    stats.deltas_recorded += n;
                    stats.total_new_tokens += toks;
                }
            }
            "codex" => {
                let files = discover_codex_jsonl_files(&home, &repo_str, session_id.as_deref());
                for path in files {
                    stats.files_scanned += 1;
                    let (n, toks, rl_updated) =
                        tail_codex_jsonl(conn, peer_id, &account_id, &path)?;
                    stats.deltas_recorded += n;
                    stats.total_new_tokens += toks;
                    stats.codex_rate_limits_updated += rl_updated;
                }
            }
            "agy" => {
                let files = discover_agy_jsonl_files(&home, &repo_str, session_id.as_deref());
                for (path, is_subagent) in files {
                    stats.files_scanned += 1;
                    let (n, toks) =
                        tail_agy_jsonl(conn, peer_id, &account_id, &path, is_subagent)?;
                    stats.deltas_recorded += n;
                    stats.total_new_tokens += toks;
                }
            }
            _ => {}
        }
    }

    Ok(stats)
}

fn encode_claude_project_dir(p: &Path) -> String {
    p.display()
        .to_string()
        .chars()
        .map(|c| if c == '/' || c == '.' || c == '_' { '-' } else { c })
        .collect()
}

/// Coordinator-scoped Claude JSONL discovery (`I4`): strictly limits session reader discovery to
/// the coordinator's own worktree/state directory (`peerswarm.state/peers/<peer_id>`) or an
/// explicitly pinned `session_id`, preventing personal interactive repo-root sessions from
/// leaking into the coordinator's transcript stream.
pub(crate) fn discover_claude_coordinator_jsonl_files(
    home: &Path,
    ws: &Workspace,
    peer_id: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let projects_dir = home.join(".claude").join("projects");
    if !projects_dir.is_dir() {
        return Vec::new();
    }
    let peer_prefix = encode_claude_project_dir(&ws.peers_dir.join(peer_id));
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(7 * 86400))
        .unwrap_or(std::time::UNIX_EPOCH);

    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(&projects_dir) else {
        return out;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let dir_matches_peer =
            name == peer_prefix || name.starts_with(&format!("{peer_prefix}-"));
        if !dir_matches_peer && session_id.is_none() {
            continue;
        }
        let Ok(files) = std::fs::read_dir(&dir) else {
            continue;
        };
        for f in files.flatten() {
            let p = f.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                let is_pinned = session_id
                    .map(|sid| p.file_stem().and_then(|s| s.to_str()) == Some(sid))
                    .unwrap_or(false);
                if !dir_matches_peer && !is_pinned {
                    continue;
                }
                let mtime_ok = f
                    .metadata()
                    .and_then(|m| m.modified())
                    .map(|t| t >= cutoff)
                    .unwrap_or(false);
                if mtime_ok || is_pinned {
                    out.push((p, false));
                }
            } else if dir_matches_peer && p.is_dir() {
                let sub = p.join("subagents");
                if sub.is_dir() {
                    if let Ok(srd) = std::fs::read_dir(&sub) {
                        for sf in srd.flatten() {
                            let sp = sf.path();
                            if sp.is_file()
                                && sp.extension().and_then(|e| e.to_str()) == Some("jsonl")
                            {
                                let mtime_ok = sf
                                    .metadata()
                                    .and_then(|m| m.modified())
                                    .map(|t| t >= cutoff)
                                    .unwrap_or(false);
                                if mtime_ok {
                                    out.push((sp, true));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out.sort();
    out
}

pub(crate) fn discover_claude_jsonl_files(
    home: &Path,
    ws: &Workspace,
    peer_id: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let projects_dir = home.join(".claude").join("projects");
    if !projects_dir.is_dir() {
        return Vec::new();
    }
    let root_prefix = encode_claude_project_dir(&ws.repo_root);
    let peer_prefix = encode_claude_project_dir(&ws.peers_dir.join(peer_id));
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(7 * 86400))
        .unwrap_or(std::time::UNIX_EPOCH);

    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(&projects_dir) else {
        return out;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with(&root_prefix) && !name.starts_with(&peer_prefix) {
            continue;
        }
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let Ok(files) = std::fs::read_dir(&dir) else {
            continue;
        };
        for f in files.flatten() {
            let p = f.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                let mtime_ok = f
                    .metadata()
                    .and_then(|m| m.modified())
                    .map(|t| t >= cutoff)
                    .unwrap_or(false);
                let is_pinned = session_id
                    .map(|sid| p.file_stem().and_then(|s| s.to_str()) == Some(sid))
                    .unwrap_or(false);
                if mtime_ok || is_pinned {
                    out.push((p, false));
                }
            } else if p.is_dir() {
                let sub = p.join("subagents");
                if sub.is_dir() {
                    if let Ok(srd) = std::fs::read_dir(&sub) {
                        for sf in srd.flatten() {
                            let sp = sf.path();
                            if sp.is_file()
                                && sp.extension().and_then(|e| e.to_str()) == Some("jsonl")
                            {
                                let mtime_ok = sf
                                    .metadata()
                                    .and_then(|m| m.modified())
                                    .map(|t| t >= cutoff)
                                    .unwrap_or(false);
                                if mtime_ok {
                                    out.push((sp, true));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out.sort();
    out
}

pub(crate) fn discover_codex_jsonl_files(
    home: &Path,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<PathBuf> {
    let sessions_root = home.join(".codex").join("sessions");
    if !sessions_root.is_dir() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let now = Utc::now();
    // Scan last 7 days of YYYY/MM/DD directories
    for days_ago in 0..=7 {
        let day = now - ChronoDuration::days(days_ago);
        let dir = sessions_root
            .join(format!("{:04}", day.year()))
            .join(format!("{:02}", day.month()))
            .join(format!("{:02}", day.day()));
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            if !p.is_file() || p.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            let sid_match = session_id.map(|sid| name.contains(sid)).unwrap_or(false);
            if sid_match || codex_file_matches_repo(&p, repo_str) {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

fn codex_file_matches_repo(path: &Path, repo_str: &str) -> bool {
    let Ok(f) = File::open(path) else {
        return false;
    };
    let mut reader = BufReader::new(f);
    let mut first = String::new();
    if reader.read_line(&mut first).is_err() {
        return false;
    }
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&first) {
        if let Some(cwd) = v
            .get("payload")
            .and_then(|p| p.get("cwd"))
            .and_then(|c| c.as_str())
        {
            return cwd.starts_with(repo_str);
        }
    }
    false
}

pub(crate) fn discover_agy_jsonl_files(
    home: &Path,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let brain_root = home.join(".gemini").join("antigravity-cli").join("brain");
    if !brain_root.is_dir() {
        return Vec::new();
    }
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(7 * 86400))
        .unwrap_or(std::time::UNIX_EPOCH);
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(&brain_root) else {
        return out;
    };
    for entry in rd.flatten() {
        let conv_dir = entry.path();
        if !conv_dir.is_dir() {
            continue;
        }
        let transcript = conv_dir
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        if !transcript.is_file() {
            continue;
        }
        let mtime_ok = std::fs::metadata(&transcript)
            .and_then(|m| m.modified())
            .map(|t| t >= cutoff)
            .unwrap_or(false);
        let conv_name = entry.file_name().to_string_lossy().to_string();
        let is_pinned = session_id.map(|s| s == conv_name).unwrap_or(false);
        if !mtime_ok && !is_pinned {
            continue;
        }
        if is_pinned || agy_file_matches_repo(&transcript, repo_str) {
            let is_subagent = !is_pinned && session_id.is_some();
            out.push((transcript, is_subagent));
        }
    }
    out.sort();
    out
}

fn agy_file_matches_repo(path: &Path, repo_str: &str) -> bool {
    let Ok(f) = File::open(path) else {
        return false;
    };
    let mut reader = BufReader::new(f);
    let mut line = String::new();
    for _ in 0..8 {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                if line.contains(repo_str) {
                    return true;
                }
            }
        }
    }
    false
}

fn load_cursor(conn: &Connection, path: &Path) -> Result<(u64, i64)> {
    let key = path.display().to_string();
    let row: Option<(i64, i64)> = conn
        .query_row(
            "SELECT byte_offset, last_total_tokens FROM token_cursors WHERE file_path = ?1",
            params![key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(row.map(|(o, t)| (o.max(0) as u64, t)).unwrap_or((0, 0)))
}

fn save_cursor(
    conn: &Connection,
    path: &Path,
    peer_id: &str,
    account_id: &str,
    cli: &str,
    byte_offset: u64,
    last_total: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO token_cursors (file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(file_path) DO UPDATE SET
           byte_offset = excluded.byte_offset,
           last_total_tokens = excluded.last_total_tokens,
           updated_at = excluded.updated_at",
        params![
            path.display().to_string(),
            peer_id,
            account_id,
            cli,
            byte_offset as i64,
            last_total,
            now_iso(),
        ],
    )?;
    Ok(())
}

pub fn tail_claude_jsonl(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    path: &Path,
    is_subagent: bool,
) -> Result<(usize, i64)> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return Ok((0, 0)),
    };
    let (mut offset, last_total) = load_cursor(conn, path)?;
    if meta.len() <= offset {
        return Ok((0, 0));
    }

    let file_ts = meta
        .modified()
        .ok()
        .map(|m| DateTime::<Utc>::from(m).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file);
    let session_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    let mut deltas = 0usize;
    let mut total_new = 0i64;
    let mut line = String::new();
    let mut seen_msg_ids: std::collections::HashSet<String> = std::collections::HashSet::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if !line.ends_with('\n') {
            break; // partial line being written; stop before advancing offset
        }
        offset += n as u64;
        if !line.contains("\"usage\"")
            && !line.contains("\"Agent\"")
            && !line.contains("\"agentId\"")
            && !line.contains("\"toolUseResult\"")
            && !line.contains("\"tool_result\"")
            && !is_subagent
        {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let ts = v
            .get("timestamp")
            .and_then(|x| x.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| file_ts.clone());

        // Extract subagent metadata & launch briefs from Claude subagent files or parent `Agent` calls
        if is_subagent {
            let aid = v
                .get("agentId")
                .and_then(|x| x.as_str())
                .map(|s| format!("claude:{s}"))
                .unwrap_or_else(|| format!("claude:{session_id}"));
            let role = v
                .get("querySource")
                .and_then(|x| x.as_str())
                .unwrap_or("subagent");
            let model_hint = v
                .get("params")
                .and_then(|p| p.get("model"))
                .and_then(|m| m.as_str())
                .or_else(|| v.get("message").and_then(|m| m.get("model")).and_then(|x| x.as_str()))
                .unwrap_or("");
            let brief_opt = if v.get("type").and_then(|x| x.as_str()) == Some("user") {
                v.get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(|c| c.as_str())
                    .map(|s| truncate_brief(s, 16384))
            } else {
                None
            };
            let name_hint = brief_opt
                .as_deref()
                .map(|b| first_line_title(b, 64))
                .unwrap_or_default();
            let stop_reason = v
                .get("message")
                .and_then(|m| m.get("stop_reason"))
                .and_then(|x| x.as_str());
            let sub_status = if stop_reason == Some("end_turn") {
                "completed"
            } else {
                "running"
            };
            let _ = upsert_subagent(
                conn,
                &aid,
                peer_id,
                v.get("sessionId").and_then(|x| x.as_str()).unwrap_or(""),
                &name_hint,
                role,
                model_hint,
                brief_opt.as_deref(),
                None,
                sub_status,
                &ts,
                0,
                Some(&path.display().to_string()),
            );
        } else if let Some(arr) = v
            .get("message")
            .and_then(|m| m.get("content"))
            .and_then(|c| c.as_array())
        {
            for item in arr {
                if item.get("type").and_then(|x| x.as_str()) == Some("tool_use")
                    && item.get("name").and_then(|x| x.as_str()) == Some("Agent")
                {
                    let tid = item.get("id").and_then(|x| x.as_str()).unwrap_or("");
                    let inp_obj = item.get("input");
                    let desc = inp_obj
                        .and_then(|i| i.get("description"))
                        .and_then(|x| x.as_str())
                        .unwrap_or("Claude subagent");
                    let stype = inp_obj
                        .and_then(|i| i.get("subagent_type"))
                        .and_then(|x| x.as_str())
                        .unwrap_or("general-purpose");
                    let smodel = inp_obj
                        .and_then(|i| i.get("model"))
                        .and_then(|x| x.as_str())
                        .unwrap_or("");
                    let prompt = inp_obj
                        .and_then(|i| i.get("prompt"))
                        .and_then(|x| x.as_str())
                        .map(|s| truncate_brief(s, 16384));
                    if !tid.is_empty() {
                        let _ = upsert_subagent(
                            conn,
                            &format!("claude:{tid}"),
                            peer_id,
                            &session_id,
                            desc,
                            stype,
                            smodel,
                            prompt.as_deref(),
                            None,
                            "running",
                            &ts,
                            0,
                            Some(&path.display().to_string()),
                        );
                    }
                } else if item.get("type").and_then(|x| x.as_str()) == Some("tool_result") {
                    if let Some(tid) = item.get("tool_use_id").and_then(|x| x.as_str()) {
                        let temp_id = format!("claude:{tid}");
                        let tur = v.get("toolUseResult");
                        let tur_status = tur
                            .and_then(|r| r.get("status"))
                            .and_then(|x| x.as_str())
                            .unwrap_or("");
                        if let Some(real_aid) = tur
                            .and_then(|r| r.get("agentId"))
                            .and_then(|x| x.as_str())
                            .filter(|s| !s.is_empty())
                        {
                            // Merge temporary `claude:toolu_...` row into canonical `claude:<agentId>`
                            let canon_id = format!("claude:{real_aid}");
                            let desc = tur
                                .and_then(|r| r.get("description"))
                                .and_then(|x| x.as_str())
                                .unwrap_or("");
                            let model = tur
                                .and_then(|r| r.get("resolvedModel"))
                                .and_then(|x| x.as_str())
                                .unwrap_or("");
                            let prompt = tur
                                .and_then(|r| r.get("prompt"))
                                .and_then(|x| x.as_str())
                                .map(|s| truncate_brief(s, 16384));
                            let st = if tur_status == "async_launched" {
                                "running"
                            } else {
                                "completed"
                            };
                            let _ = upsert_subagent(
                                conn,
                                &canon_id,
                                peer_id,
                                &session_id,
                                desc,
                                "",
                                model,
                                prompt.as_deref(),
                                None,
                                st,
                                &ts,
                                0,
                                Some(&path.display().to_string()),
                            );
                            let _ = conn.execute(
                                "DELETE FROM subagents WHERE id = ?1",
                                params![temp_id],
                            );
                        } else if tur_status != "async_launched" {
                            // Synchronous Agent tool_result arrived: mark completed immediately
                            let _ = conn.execute(
                                "UPDATE subagents SET status = 'completed', ended_at = COALESCE(ended_at, ?1), last_seen_at = MAX(last_seen_at, ?1) WHERE id = ?2",
                                params![ts, temp_id],
                            );
                        }
                    }
                }
            }
        }

        let Some(msg) = v.get("message") else {
            continue;
        };
        let Some(usage) = msg.get("usage") else {
            continue;
        };
        // Claude emits multiple streaming records per assistant message ID; count only rows with
        // stop_reason or deduplicate by message.id + output_tokens
        if let Some(mid) = msg.get("id").and_then(|x| x.as_str()) {
            let stop = msg.get("stop_reason").and_then(|x| x.as_str()).unwrap_or("");
            let dedup_key = format!("{mid}:{stop}");
            if stop.is_empty() || !seen_msg_ids.insert(dedup_key) {
                continue;
            }
        }
        let model = msg
            .get("model")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let inp = usage.get("input_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
        let cr = usage
            .get("cache_read_input_tokens")
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        let cw = usage
            .get("cache_creation_input_tokens")
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        let out = usage.get("output_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
        let think = usage
            .get("output_tokens_details")
            .and_then(|d| d.get("thinking_tokens"))
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        let sum = inp + cr + cw + out;
        if sum <= 0 {
            continue;
        }
        if is_subagent {
            let aid = v
                .get("agentId")
                .and_then(|x| x.as_str())
                .map(|s| format!("claude:{s}"))
                .unwrap_or_else(|| format!("claude:{session_id}"));
            let _ = conn.execute(
                "UPDATE subagents SET total_tokens = total_tokens + ?1, last_seen_at = ?2, model = CASE WHEN model = '' THEN ?3 ELSE model END WHERE id = ?4",
                params![sum, ts, model, aid],
            );
        }

        conn.execute(
            "INSERT INTO token_deltas
                (peer_id, account_id, model, session_id, is_subagent,
                 input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                peer_id,
                account_id,
                model,
                session_id,
                if is_subagent { 1 } else { 0 },
                inp,
                cr,
                cw,
                out,
                think,
                ts,
            ],
        )?;
        deltas += 1;
        total_new += sum;
    }

    save_cursor(
        conn,
        path,
        peer_id,
        account_id,
        "claude",
        offset,
        last_total + total_new,
    )?;
    Ok((deltas, total_new))
}

fn is_opaque_encrypted_blob(s: &str) -> bool {
    let t = s.trim();
    t.starts_with("gAAAAA") && t.len() >= 64 && !t.chars().any(char::is_whitespace)
}

fn codex_thread_uuid_from_stem(stem: &str) -> Option<&str> {
    if stem.len() < 36 {
        return None;
    }
    let tail = &stem[stem.len() - 36..];
    let bytes = tail.as_bytes();
    if bytes[8] != b'-' || bytes[13] != b'-' || bytes[18] != b'-' || bytes[23] != b'-' {
        return None;
    }
    if bytes
        .iter()
        .enumerate()
        .all(|(i, &b)| matches!(i, 8 | 13 | 18 | 23) || b.is_ascii_hexdigit())
    {
        Some(tail)
    } else {
        None
    }
}

pub(crate) fn codex_rollout_is_child(path: &Path) -> bool {
    let Ok(f) = File::open(path) else {
        return false;
    };
    let mut reader = BufReader::new(f);
    let mut first = String::new();
    if reader.read_line(&mut first).is_err() {
        return false;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&first) else {
        return false;
    };
    let Some(pl) = v.get("payload") else {
        return false;
    };
    pl.get("parent_thread_id")
        .and_then(|x| x.as_str())
        .map(|s| !s.is_empty())
        .unwrap_or(false)
        || pl
            .get("forked_from_id")
            .and_then(|x| x.as_str())
            .map(|s| !s.is_empty())
            .unwrap_or(false)
}

pub fn tail_codex_jsonl(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    path: &Path,
) -> Result<(usize, i64, usize)> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return Ok((0, 0, 0)),
    };
    let (mut offset, mut last_total) = load_cursor(conn, path)?;
    if meta.len() <= offset {
        return Ok((0, 0, 0));
    }

    let file_ts = meta
        .modified()
        .ok()
        .map(|m| DateTime::<Utc>::from(m).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file);
    let session_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    // Detect child rollouts both via `session_meta.parent_thread_id`/`forked_from_id`
    // (works even if the child file is tailed before the parent's `SubAgentActivity` flushes)
    // and via matching `codex:<uuid>` rows in `subagents`.
    let has_fork_header = codex_rollout_is_child(path);
    let child_sub: Option<(String, String)> = codex_thread_uuid_from_stem(&session_id).and_then(|uuid| {
        let sub_id = format!("codex:{uuid}");
        conn.query_row(
            "SELECT started_at FROM subagents WHERE id = ?1",
            params![sub_id],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .map(|started_at| (sub_id, started_at))
    });
    let is_child_rollout = has_fork_header || child_sub.is_some();
    // On an initial scan from byte 0 of a real forked child rollout, skip all forked parent
    // history lines until the child receives its own `agent_message` (`NEW_TASK`).
    let mut in_child_own_turn = !has_fork_header || offset > 0;

    let mut deltas = 0usize;
    let mut total_new = 0i64;
    let mut rl_updated = 0usize;
    let mut latest_rl: Option<ParsedUsage> = None;
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if !line.ends_with('\n') {
            break;
        }
        offset += n as u64;
        if is_child_rollout && !in_child_own_turn {
            if line.contains("\"agent_message\"") && line.contains("NEW_TASK") {
                in_child_own_turn = true;
            }
            continue;
        }
        let maybe_child_msg = child_sub.is_some()
            && line.contains("\"assistant\"")
            && line.contains("\"message\"");
        if !line.contains("\"token_count\"")
            && !line.contains("\"spawn_agent\"")
            && !line.contains("\"SubAgentActivity\"")
            && !maybe_child_msg
        {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let Some(payload) = v.get("payload") else {
            continue;
        };

        // Extra timestamp guard for child rollouts resumed mid-stream
        if let Some((_, ref started_at)) = child_sub {
            if let Some(ts) = v.get("timestamp").and_then(|x| x.as_str()) {
                if ts < started_at.as_str() {
                    continue;
                }
            }
        }

        // 1. Capture Codex SubAgentActivity lifecycle events (started/interacted/completed/failed).
        // These carry plaintext `agent_path`, `model`, `reasoning_effort`, and `agent_thread_id`,
        // allowing clean deduplication with `spawn_agent` and accurate completion tracking.
        if payload.get("type").and_then(|x| x.as_str()) == Some("item_completed")
            && payload
                .get("item")
                .and_then(|i| i.get("type"))
                .and_then(|x| x.as_str())
                == Some("SubAgentActivity")
        {
            if let Some(item) = payload.get("item") {
                let ts = v
                    .get("timestamp")
                    .and_then(|x| x.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| file_ts.clone());
                let kind = item.get("kind").and_then(|x| x.as_str()).unwrap_or("");
                let call_id = item.get("id").and_then(|x| x.as_str()).unwrap_or("");
                let thread_id = item
                    .get("agent_thread_id")
                    .and_then(|x| x.as_str())
                    .unwrap_or("");
                let agent_path = item
                    .get("agent_path")
                    .and_then(|x| x.as_str())
                    .unwrap_or("");
                let clean_name = agent_path
                    .trim_start_matches("/root/")
                    .trim_start_matches('/')
                    .to_string();
                let model_base = item.get("model").and_then(|x| x.as_str()).unwrap_or("");
                let effort = item
                    .get("reasoning_effort")
                    .and_then(|x| x.as_str())
                    .unwrap_or("");
                let model_label = if !model_base.is_empty() && !effort.is_empty() {
                    format!("{model_base} ({effort})")
                } else if !model_base.is_empty() {
                    model_base.to_string()
                } else {
                    "codex".to_string()
                };

                if !thread_id.is_empty() {
                    let canonical_id = format!("codex:{thread_id}");
                    match kind {
                        "started" => {
                            let temp_id = format!("codex:{call_id}");
                            let (prev_role, prev_brief): (Option<String>, Option<String>) = if !call_id.is_empty() {
                                let res = conn
                                    .query_row(
                                        "SELECT role, brief FROM subagents WHERE id = ?1",
                                        params![temp_id],
                                        |r| Ok((r.get::<_, String>(0).ok(), r.get::<_, String>(1).ok())),
                                    )
                                    .unwrap_or((None, None));
                                let _ = conn.execute("DELETE FROM subagents WHERE id = ?1", params![temp_id]);
                                res
                            } else {
                                (None, None)
                            };
                            let role = prev_role.as_deref().filter(|s| !s.is_empty()).unwrap_or("worker");
                            let fallback_brief = format!(
                                "Codex subagent {} (prompt encrypted server-side by OpenAI API)",
                                if agent_path.is_empty() { &clean_name } else { agent_path }
                            );
                            let brief = prev_brief
                                .filter(|b| !b.trim().is_empty() && !is_opaque_encrypted_blob(b))
                                .unwrap_or(fallback_brief);
                            let name = if clean_name.is_empty() {
                                format!("codex-{role}")
                            } else {
                                clean_name
                            };
                            let _ = upsert_subagent(
                                conn,
                                &canonical_id,
                                peer_id,
                                &session_id,
                                &name,
                                role,
                                &model_label,
                                Some(&brief),
                                None,
                                "running",
                                &ts,
                                0,
                                Some(&path.display().to_string()),
                            );
                        }
                        "completed" | "failed" => {
                            let updated = conn
                                .execute(
                                    "UPDATE subagents
                                     SET status = ?1,
                                         last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END,
                                         ended_at = COALESCE(ended_at, ?2)
                                     WHERE id = ?3",
                                    params![kind, ts, canonical_id],
                                )
                                .unwrap_or(0);
                            if updated == 0 && !clean_name.is_empty() {
                                let _ = upsert_subagent(
                                    conn,
                                    &canonical_id,
                                    peer_id,
                                    &session_id,
                                    &clean_name,
                                    "worker",
                                    &model_label,
                                    None,
                                    None,
                                    kind,
                                    &ts,
                                    0,
                                    Some(&path.display().to_string()),
                                );
                            }
                        }
                        "interacted" => {
                            let _ = conn.execute(
                                "UPDATE subagents
                                 SET last_seen_at = CASE WHEN ?1 > last_seen_at THEN ?1 ELSE last_seen_at END
                                 WHERE id = ?2",
                                params![ts, canonical_id],
                            );
                        }
                        _ => {}
                    }
                }
            }
            continue;
        }

        // 2. Capture Codex subagent spawns (`spawn_agent` tool calls) — never store OpenAI
        // server-encrypted Fernet `gAAAAA...` blobs as subagent names or briefs.
        if payload.get("name").and_then(|x| x.as_str()) == Some("spawn_agent")
            || payload
                .get("type")
                .and_then(|x| x.as_str())
                .map(|t| t == "function_call")
                .unwrap_or(false)
                && payload.get("name").and_then(|x| x.as_str()) == Some("spawn_agent")
        {
            let ts = v
                .get("timestamp")
                .and_then(|x| x.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| file_ts.clone());
            let call_id = payload
                .get("call_id")
                .or_else(|| payload.get("id"))
                .and_then(|x| x.as_str())
                .unwrap_or("sub");
            let args_v: serde_json::Value = payload
                .get("arguments")
                .and_then(|a| a.as_str())
                .and_then(|s| serde_json::from_str(s).ok())
                .or_else(|| payload.get("arguments").cloned())
                .unwrap_or(serde_json::Value::Null);
            let role = args_v
                .get("agent_type")
                .or_else(|| args_v.get("role"))
                .and_then(|x| x.as_str())
                .unwrap_or("worker");
            let raw_prompt = args_v
                .get("message")
                .or_else(|| args_v.get("prompt"))
                .or_else(|| args_v.get("task"))
                .and_then(|x| x.as_str());
            let plain_prompt = raw_prompt
                .filter(|s| !s.trim().is_empty() && !is_opaque_encrypted_blob(s))
                .map(|s| truncate_brief(s, 16384));
            let name = args_v
                .get("task_name")
                .or_else(|| args_v.get("nickname"))
                .or_else(|| args_v.get("name"))
                .and_then(|x| x.as_str())
                .map(|s| s.trim_start_matches("/root/").trim_start_matches('/').to_string())
                .filter(|s| !s.is_empty() && !is_opaque_encrypted_blob(s))
                .or_else(|| plain_prompt.as_deref().map(|b| first_line_title(b, 56)))
                .unwrap_or_else(|| format!("codex-{role}"));
            let brief = plain_prompt.or_else(|| {
                raw_prompt
                    .filter(|s| is_opaque_encrypted_blob(s))
                    .map(|_| format!("Codex subagent /root/{name} (prompt encrypted server-side by OpenAI API)"))
            });
            let _ = upsert_subagent(
                conn,
                &format!("codex:{call_id}"),
                peer_id,
                &session_id,
                &name,
                role,
                args_v.get("model").and_then(|x| x.as_str()).unwrap_or("codex"),
                brief.as_deref(),
                None,
                "running",
                &ts,
                0,
                Some(&path.display().to_string()),
            );
            continue;
        }

        // 3. For child subagent rollouts, capture plaintext worker updates/verdicts into `brief`
        // (only for messages emitted after the child started, skipping forked parent history).
        if let Some((ref sub_id, ref started_at)) = child_sub {
            if payload.get("type").and_then(|x| x.as_str()) == Some("message")
                && payload.get("role").and_then(|x| x.as_str()) == Some("assistant")
            {
                let ts = v
                    .get("timestamp")
                    .and_then(|x| x.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| file_ts.clone());
                if ts.as_str() >= started_at.as_str() {
                    if let Some(arr) = payload.get("content").and_then(|c| c.as_array()) {
                        let txt: String = arr
                            .iter()
                            .filter_map(|c| c.get("text").and_then(|t| t.as_str()))
                            .collect::<Vec<_>>()
                            .join("\n");
                        let trimmed = txt.trim();
                        if !trimmed.is_empty() && !is_opaque_encrypted_blob(trimmed) {
                            let summary = truncate_brief(&format!("[worker] {trimmed}"), 4096);
                            let _ = conn.execute(
                                "UPDATE subagents
                                 SET brief = CASE
                                       WHEN brief = '' OR brief LIKE 'Codex subagent %' OR brief LIKE '[worker] %'
                                       THEN ?1 ELSE brief END,
                                     last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END
                                 WHERE id = ?3",
                                params![summary, ts, sub_id],
                            );
                        }
                    }
                }
                continue;
            }
        }

        if payload.get("type").and_then(|x| x.as_str()) != Some("token_count") {
            continue;
        }
        if let Some(info) = payload.get("info") {
            let cum_total = info
                .get("total_token_usage")
                .and_then(|t| t.get("total_tokens"))
                .and_then(|x| x.as_i64())
                .unwrap_or(0);
            if let Some((ref sub_id, _)) = child_sub {
                if cum_total > 0 {
                    let ts = v
                        .get("timestamp")
                        .and_then(|x| x.as_str())
                        .map(str::to_string)
                        .unwrap_or_else(|| file_ts.clone());
                    let _ = conn.execute(
                        "UPDATE subagents
                         SET total_tokens = CASE WHEN ?1 > total_tokens THEN ?1 ELSE total_tokens END,
                             last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END
                         WHERE id = ?3",
                        params![cum_total, ts, sub_id],
                    );
                }
            }
            if cum_total > last_total {
                if let Some(last_u) = info.get("last_token_usage") {
                    let inp_all = last_u.get("input_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
                    let cr = last_u
                        .get("cached_input_tokens")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(0);
                    let cw = last_u
                        .get("cache_write_input_tokens")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(0);
                    let inp = (inp_all - cr).max(0);
                    let out = last_u.get("output_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
                    let think = last_u
                        .get("reasoning_output_tokens")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(0);
                    let sum = inp + cr + cw + out;
                    if sum > 0 {
                        let ts = v
                            .get("timestamp")
                            .and_then(|x| x.as_str())
                            .map(str::to_string)
                            .unwrap_or_else(|| file_ts.clone());
                        let is_sub_i = if child_sub.is_some() { 1 } else { 0 };
                        conn.execute(
                            "INSERT INTO token_deltas
                                (peer_id, account_id, model, session_id, is_subagent,
                                 input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                            params![peer_id, account_id, "codex", session_id, is_sub_i, inp, cr, cw, out, think, ts],
                        )?;
                        deltas += 1;
                        total_new += sum;
                    }
                }
                last_total = cum_total;
            }
        }

        if let Some(rl) = payload.get("rate_limits") {
            if let Some(parsed) = parse_codex_jsonl_rate_limits(rl) {
                latest_rl = Some(parsed);
            }
        }
    }

    if let Some(rl) = latest_rl {
        record_usage_snapshot(conn, peer_id, account_id, &rl)?;
        rl_updated += 1;
    }

    save_cursor(conn, path, peer_id, account_id, "codex", offset, last_total)?;
    Ok((deltas, total_new, rl_updated))
}

/// A record gives no reading time. Codex writes the limits it has saved, which can be old, with a new event time, and
/// can copy an earlier credit balance into them.
pub fn parse_codex_jsonl_rate_limits(rl: &serde_json::Value) -> Option<ParsedUsage> {
    let mut out = ParsedUsage {
        source: "jsonl".to_string(),
        ..Default::default()
    };
    let mut any = false;
    for key in ["primary", "secondary"] {
        if let Some(obj) = rl.get(key).filter(|v| v.is_object()) {
            let used = obj.get("used_percent").and_then(|x| x.as_f64());
            let win_mins = obj.get("window_minutes").and_then(|x| x.as_i64()).unwrap_or(0);
            let resets_at = obj
                .get("resets_at")
                .and_then(|x| x.as_i64())
                .and_then(|ep| DateTime::<Utc>::from_timestamp(ep, 0))
                .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
            if let Some(u) = used {
                let rem = (100.0 - u).clamp(0.0, 100.0);
                if win_mins >= 1440 || (win_mins == 0 && key == "primary") {
                    out.weekly_remaining_pct = Some(rem);
                    out.weekly_resets_at = resets_at;
                } else {
                    out.five_hour_remaining_pct = Some(rem);
                    out.five_hour_resets_at = resets_at;
                }
                any = true;
            }
        }
    }
    if let Some(bal) = rl
        .get("credits")
        .and_then(|c| c.get("balance"))
        .and_then(|b| b.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| b.as_f64()))
    {
        out.credits_balance = Some(bal);
    }
    if !any {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

pub fn tail_agy_jsonl(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    path: &Path,
    is_subagent: bool,
) -> Result<(usize, i64)> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return Ok((0, 0)),
    };
    let (mut offset, last_total) = load_cursor(conn, path)?;
    if meta.len() <= offset {
        return Ok((0, 0));
    }

    let file_ts = meta
        .modified()
        .ok()
        .map(|m| DateTime::<Utc>::from(m).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file);
    let session_id = path
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.file_name())
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    let mut deltas = 0usize;
    let mut total_new = 0i64;
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if !line.ends_with('\n') {
            break;
        }
        offset += n as u64;
        if !line.contains("\"input_tokens\"")
            && !line.contains("\"output_tokens\"")
            && !line.contains("invoke_subagent")
            && !line.contains("conversationId")
        {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let ts = v
            .get("created_at")
            .and_then(|x| x.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| file_ts.clone());

        // Capture Agy child conversationId from `Created the following subagent:` tool outputs
        // and migrate the preceding `agy:<parent>:s<step>:<idx>` row to canonical `agy:<child_uuid>`
        // so the child's own `transcript.jsonl` updates its tokens and live `last_seen_at`.
        if let Some(content) = v.get("content").and_then(|x| x.as_str()) {
            if content.contains("Created the following subagent:") && content.contains("conversationId") {
                static AGY_CONV_RE: OnceLock<Regex> = OnceLock::new();
                let re = AGY_CONV_RE.get_or_init(|| {
                    Regex::new(r#""conversationId"\s*:\s*"([0-9a-fA-F-]{36})""#).unwrap()
                });
                if let Some(cap) = re.captures(content) {
                    let child_uuid = cap[1].to_string();
                    let canonical_id = format!("agy:{child_uuid}");
                    let prefix = format!("agy:{session_id}:s%");
                    let pending: Option<(String, String, String, String, String, String)> = conn
                        .query_row(
                            "SELECT id, name, role, model, brief, started_at
                             FROM subagents
                             WHERE peer_id = ?1 AND id LIKE ?2
                             ORDER BY started_at DESC, id DESC LIMIT 1",
                            params![peer_id, prefix],
                            |r| {
                                Ok((
                                    r.get(0)?,
                                    r.get(1)?,
                                    r.get(2)?,
                                    r.get(3)?,
                                    r.get(4)?,
                                    r.get(5)?,
                                ))
                            },
                        )
                        .optional()
                        .unwrap_or(None);
                    if let Some((old_id, name, role, smodel, brief, started_at)) = pending {
                        let _ = conn.execute("DELETE FROM subagents WHERE id = ?1", params![old_id]);
                        let _ = upsert_subagent(
                            conn,
                            &canonical_id,
                            peer_id,
                            &session_id,
                            name.trim_matches('"'),
                            role.trim_matches('"'),
                            smodel.trim_matches('"'),
                            if brief.is_empty() { None } else { Some(brief.as_str()) },
                            None,
                            "running",
                            &started_at,
                            0,
                            Some(&path.display().to_string()),
                        );
                    }
                }
            }
        }

        // Extract Agy `invoke_subagent` calls (Role, TypeName, Model, Prompt brief!)
        if let Some(tcs) = v.get("tool_calls").and_then(|x| x.as_array()) {
            for (idx, tc) in tcs.iter().enumerate() {
                if tc.get("name").and_then(|x| x.as_str()) == Some("invoke_subagent") {
                    let args = tc.get("args").unwrap_or(&serde_json::Value::Null);
                    let role = args
                        .get("Role")
                        .and_then(|x| x.as_str())
                        .unwrap_or("Subagent")
                        .trim_matches('"');
                    let tname = args
                        .get("TypeName")
                        .and_then(|x| x.as_str())
                        .unwrap_or("self")
                        .trim_matches('"');
                    let smodel = args
                        .get("Model")
                        .and_then(|x| x.as_str())
                        .unwrap_or("inherit")
                        .trim_matches('"');
                    let prompt = args
                        .get("Prompt")
                        .and_then(|x| x.as_str())
                        .map(|s| truncate_brief(s, 16384));
                    let step = v.get("step_index").and_then(|x| x.as_i64()).unwrap_or(0);
                    let sid = format!("agy:{session_id}:s{step}:{idx}");
                    let _ = upsert_subagent(
                        conn,
                        &sid,
                        peer_id,
                        &session_id,
                        role,
                        tname,
                        smodel,
                        prompt.as_deref(),
                        None,
                        "running",
                        &ts,
                        0,
                        Some(&path.display().to_string()),
                    );
                }
            }
        }

        let inp = v.get("input_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
        let cr = v.get("cache_read_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
        let out = v.get("output_tokens").and_then(|x| x.as_i64()).unwrap_or(0);
        let sum = inp + cr + out;
        if sum <= 0 {
            continue;
        }
        let model = v
            .get("model")
            .and_then(|x| x.as_str())
            .unwrap_or("agy")
            .to_string();

        conn.execute(
            "INSERT INTO token_deltas
                (peer_id, account_id, model, session_id, is_subagent,
                 input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, 0, ?9)",
            params![
                peer_id,
                account_id,
                model,
                session_id,
                if is_subagent { 1 } else { 0 },
                inp,
                cr,
                out,
                ts,
            ],
        )?;
        // Attribute child transcript tokens & live heartbeat back onto `agy:<child_uuid>`
        if !session_id.is_empty() {
            let child_key = format!("agy:{session_id}");
            let _ = conn.execute(
                "UPDATE subagents
                 SET total_tokens = total_tokens + ?1,
                     last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END,
                     model = CASE WHEN model IN ('', 'inherit', '\"inherit\"') THEN ?3 ELSE model END
                 WHERE id = ?4",
                params![sum, ts, model, child_key],
            );
        }
        deltas += 1;
        total_new += sum;
    }

    save_cursor(
        conn,
        path,
        peer_id,
        account_id,
        "agy",
        offset,
        last_total + total_new,
    )?;
    Ok((deltas, total_new))
}

/// Reconcile Antigravity's live tmux subagent footer (`● Agent(<type>: <Role>) · ...`)
/// against SQLite `subagents` so long-running Agy subagents (e.g. waiting on GPU/build jobs
/// for >10 min between LLM steps) stay `running` and finish cleanly the moment they leave the footer.
pub fn sync_agy_pane_subagents(conn: &Connection, peer_id: &str, plain_pane: &str) -> Result<()> {
    let lines: Vec<&str> = plain_pane.lines().collect();
    let tail_start = lines.len().saturating_sub(35);
    let tail = &lines[tail_start..];
    let has_agy_footer = tail
        .iter()
        .any(|l| l.contains("? for shortcuts") || l.contains("subagent(s)") || l.contains("● Agent("));
    if !has_agy_footer {
        return Ok(());
    }

    static AGENT_LINE_RE: OnceLock<Regex> = OnceLock::new();
    let re = AGENT_LINE_RE.get_or_init(|| {
        Regex::new(r"●\s*Agent\(([^:()]+):\s*([^)]+)\)").unwrap()
    });
    static SUB_COUNT_RE: OnceLock<Regex> = OnceLock::new();
    let cnt_re = SUB_COUNT_RE.get_or_init(|| Regex::new(r"(\d+)\s+subagent\(s\)").unwrap());

    let mut active_roles: Vec<(String, String)> = Vec::new();
    let mut footer_count: Option<usize> = None;
    for l in tail {
        if let Some(c) = re.captures(l) {
            let t = c[1].trim().to_string();
            let role = c[2].trim().to_string();
            if !role.is_empty() && !active_roles.iter().any(|(_, r)| r.eq_ignore_ascii_case(&role)) {
                active_roles.push((t, role));
            }
        }
        if let Some(c) = cnt_re.captures(l) {
            footer_count = c[1].parse::<usize>().ok();
        }
    }

    let now = now_iso();
    let mut matched_ids: Vec<String> = Vec::new();

    for (agent_type, role_name) in &active_roles {
        let lower_role = role_name.to_ascii_lowercase();
        let existing_id: Option<String> = conn
            .query_row(
                "SELECT id FROM subagents
                 WHERE peer_id = ?1
                   AND LOWER(TRIM(name, '\"')) = ?2
                 ORDER BY started_at DESC LIMIT 1",
                params![peer_id, lower_role],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None);

        if let Some(id) = existing_id {
            let _ = conn.execute(
                "UPDATE subagents
                 SET status = 'running',
                     last_seen_at = ?1,
                     ended_at = NULL,
                     name = TRIM(name, '\"'),
                     role = CASE WHEN TRIM(role, '\"') = '' THEN ?2 ELSE TRIM(role, '\"') END
                 WHERE id = ?3",
                params![now, agent_type, id],
            );
            matched_ids.push(id);
        } else {
            let slug: String = lower_role
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let id = format!("agy:pane:{}", slug.trim_matches('-'));
            let _ = upsert_subagent(
                conn,
                &id,
                peer_id,
                "live-pane",
                role_name,
                agent_type,
                "gemini-4-neon",
                None,
                None,
                "running",
                &now,
                0,
                None,
            );
            matched_ids.push(id);
        }
    }

    // Only auto-complete unmatched `agy` subagents when the footer is expanded (or explicitly shows
    // zero subagents). If the user collapsed the footer (`N subagent(s)` with 0 visible `● Agent(` lines),
    // leave existing running rows untouched.
    let collapsed = active_roles.is_empty() && footer_count.unwrap_or(0) > 0;
    if !collapsed {
        let grace_cutoff = (Utc::now() - ChronoDuration::seconds(45))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut stmt = conn.prepare(
            "SELECT id, started_at FROM subagents WHERE peer_id = ?1 AND status = 'running'",
        )?;
        let running_rows: Vec<(String, String)> = stmt
            .query_map(params![peer_id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();
        for (id, started_at) in running_rows {
            if !matched_ids.contains(&id) && started_at.as_str() < grace_cutoff.as_str() {
                let _ = conn.execute(
                    "UPDATE subagents SET status = 'completed', ended_at = COALESCE(ended_at, ?1) WHERE id = ?2",
                    params![now, id],
                );
            }
        }
    }

    Ok(())
}

/// Sample local GPUs via `nvidia-smi` and record snapshots in SQLite.
#[derive(Debug, Clone, Serialize)]
pub struct ExternalHostDisk {
    pub path: String,
    pub available_gib: f64,
    pub total_gib: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExternalHostTelemetry {
    pub host: String,
    pub cpu_pct: Option<f64>,
    pub ram_available_gib: Option<f64>,
    pub ram_total_gib: Option<f64>,
    pub disks: Vec<ExternalHostDisk>,
    pub updated_ts_ms: i64,
}

fn expand_tilde(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(raw)
}

fn alias_host(ws: &Workspace, raw_host: &str) -> String {
    ws.config
        .telemetry
        .host_aliases
        .get(raw_host)
        .cloned()
        .unwrap_or_else(|| raw_host.to_string())
}

/// Sample fleet GPU telemetry from an external read-only SQLite DB (e.g. gpu-powerd-webui /
/// nvidiatempgraph) when configured and readable, falling back transparently to local `nvidia-smi`.
pub fn sample_gpus(ws: &Workspace, conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    if let Some(db_str) = ws.config.telemetry.external_gpu_db.as_deref() {
        let path = expand_tilde(db_str);
        if path.is_file() {
            match sample_external_gpu_db(ws, conn, &path) {
                Ok(recs) if !recs.is_empty() => return Ok(recs),
                Ok(_) => {}
                Err(err) => {
                    append_swarm_log(
                        ws,
                        "WARN",
                        "telemetry",
                        &format!(
                            "external GPU DB {} read failed ({err}); falling back to local nvidia-smi",
                            path.display()
                        ),
                    );
                }
            }
        }
    }
    sample_local_gpus(conn)
}

pub fn sample_external_gpu_db(
    ws: &Workspace,
    conn: &Connection,
    ext_path: &Path,
) -> Result<Vec<GpuSnapshotRecord>> {
    let ext = Connection::open_with_flags(
        ext_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    ext.busy_timeout(Duration::from_secs(2))?;

    let cutoff_ms = Utc::now().timestamp_millis() - 180_000;
    let mut stmt = ext.prepare(
        "SELECT s.host, s.gpu, COALESCE(s.name, ''), COALESCE(s.util, 0.0),
                COALESCE(s.mem_used, 0.0), COALESCE(s.mem_total, 0.0),
                COALESCE(s.temp, 0.0), COALESCE(s.power, 0.0)
         FROM samples s
         INNER JOIN (
             SELECT host, gpu, MAX(ts) AS max_ts
             FROM samples
             WHERE ts >= ?1
             GROUP BY host, gpu
         ) latest ON s.host = latest.host AND s.gpu = latest.gpu AND s.ts = latest.max_ts
         ORDER BY s.host, s.gpu",
    )?;

    let now = now_iso();
    let mut records = Vec::new();
    let rows = stmt.query_map(params![cutoff_ms], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, f64>(3)?,
            r.get::<_, f64>(4)?,
            r.get::<_, f64>(5)?,
            r.get::<_, f64>(6)?,
            r.get::<_, f64>(7)?,
        ))
    })?;

    for row in rows {
        let (raw_host, gpu_idx, name, util, mem_used_gib, mem_total_gib, temp, power) = row?;
        let host = alias_host(ws, &raw_host);
        let mem_used_mb = (mem_used_gib * 1024.0).round() as i64;
        let mem_total_mb = (mem_total_gib * 1024.0).round() as i64;
        conn.execute(
            "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![host, gpu_idx, name, util, mem_used_mb, mem_total_mb, temp, power, now],
        )?;
        let id = conn.last_insert_rowid();
        records.push(GpuSnapshotRecord {
            id,
            host,
            gpu_index: gpu_idx,
            name,
            util_pct: util,
            mem_used_mb,
            mem_total_mb,
            temp_c: temp,
            power_w: power,
            created_at: now.clone(),
        });
    }

    let cutoff = (Utc::now() - ChronoDuration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "DELETE FROM gpu_snapshots WHERE created_at < ?1",
        params![cutoff],
    );
    Ok(records)
}

/// Read latest CPU, RAM, and disk metrics per host directly from `external_gpu_db` (read-only).
pub fn read_external_host_telemetry(ws: &Workspace) -> Vec<ExternalHostTelemetry> {
    let Some(db_str) = ws.config.telemetry.external_gpu_db.as_deref() else {
        return Vec::new();
    };
    let path = expand_tilde(db_str);
    if !path.is_file() {
        return Vec::new();
    }
    let Ok(ext) = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Vec::new();
    };
    let _ = ext.busy_timeout(Duration::from_secs(2));
    let cutoff_ms = Utc::now().timestamp_millis() - 180_000;
    let mut map: BTreeMap<String, ExternalHostTelemetry> = BTreeMap::new();

    if let Ok(mut stmt) = ext.prepare(
        "SELECT h.host, h.cpu_percent, h.ram_available, h.ram_total, h.ts
         FROM host_samples h
         INNER JOIN (
             SELECT host, MAX(ts) AS max_ts FROM host_samples WHERE ts >= ?1 GROUP BY host
         ) latest ON h.host = latest.host AND h.ts = latest.max_ts",
    ) {
        if let Ok(rows) = stmt.query_map(params![cutoff_ms], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<f64>>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, i64>(4)?,
            ))
        }) {
            for r in rows.flatten() {
                let host = alias_host(ws, &r.0);
                map.insert(
                    host.clone(),
                    ExternalHostTelemetry {
                        host,
                        cpu_pct: r.1,
                        ram_available_gib: r.2,
                        ram_total_gib: r.3,
                        disks: Vec::new(),
                        updated_ts_ms: r.4,
                    },
                );
            }
        }
    }

    if let Ok(mut stmt) = ext.prepare(
        "SELECT d.host, d.path, COALESCE(d.available, 0.0), COALESCE(d.total, 0.0), d.ts
         FROM disk_samples d
         INNER JOIN (
             SELECT host, path, MAX(ts) AS max_ts FROM disk_samples WHERE ts >= ?1 GROUP BY host, path
         ) latest ON d.host = latest.host AND d.path = latest.path AND d.ts = latest.max_ts",
    ) {
        if let Ok(rows) = stmt.query_map(params![cutoff_ms], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, f64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        }) {
            for r in rows.flatten() {
                let host = alias_host(ws, &r.0);
                let entry = map.entry(host.clone()).or_insert_with(|| ExternalHostTelemetry {
                    host,
                    cpu_pct: None,
                    ram_available_gib: None,
                    ram_total_gib: None,
                    disks: Vec::new(),
                    updated_ts_ms: r.4,
                });
                entry.disks.push(ExternalHostDisk {
                    path: r.1,
                    available_gib: (r.2 * 10.0).round() / 10.0,
                    total_gib: (r.3 * 10.0).round() / 10.0,
                });
            }
        }
    }

    for entry in map.values_mut() {
        let primary = ws
            .config
            .telemetry
            .primary_disk_paths
            .get(&entry.host)
            .map(String::as_str);
        sort_host_disks(&mut entry.disks, primary);
    }

    map.into_values().collect()
}

pub(crate) fn sort_host_disks(disks: &mut [ExternalHostDisk], primary_path: Option<&str>) {
    let want = primary_path.map(str::trim).filter(|s| !s.is_empty());
    disks.sort_by(|a, b| {
        let a_pri = want.map(|w| a.path == w).unwrap_or(false);
        let b_pri = want.map(|w| b.path == w).unwrap_or(false);
        b_pri
            .cmp(&a_pri)
            .then_with(|| b.total_gib.total_cmp(&a.total_gib))
            .then_with(|| a.path.cmp(&b.path))
    });
}

/// Zero-token GPU-idle watchdog: alerts `master` once per cooldown window when primary compute
/// GPUs sit below `idle_util_threshold_pct` with no held hardware locks or running durable jobs
/// for >= `idle_alert_mins` while open work items exist.
pub fn evaluate_gpu_idle_alert(ws: &Workspace, conn: &Connection) -> Result<bool> {
    let cfg = &ws.config.telemetry;
    if cfg.idle_alert_mins == 0 {
        return Ok(false);
    }

    // Open work items? If none exist, cluster is legitimately idle.
    let open_items: i64 = conn.query_row(
        "SELECT COUNT(*) FROM items WHERE status IN ('open', 'in_progress', 'review')",
        [],
        |r| r.get(0),
    )?;
    if open_items == 0 {
        let _ = delete_meta(conn, "gpu_idle_since");
        return Ok(false);
    }

    // Any active non-CPU hardware lock or running durable job?
    let held_hw: i64 = conn.query_row(
        "SELECT COUNT(DISTINCT resource) FROM resource_allocations
         WHERE resource NOT IN ('build', 'cpu-gate')",
        [],
        |r| r.get(0),
    )?;
    let running_jobs: i64 = conn.query_row(
        "SELECT COUNT(*) FROM jobs WHERE status = 'running'",
        [],
        |r| r.get(0),
    )?;
    if held_hw > 0 || running_jobs > 0 {
        let _ = delete_meta(conn, "gpu_idle_since");
        return Ok(false);
    }

    let gpus = latest_gpus(conn)?;
    let tracked: Vec<&GpuSnapshotRecord> = if cfg.alert_hosts.is_empty() {
        gpus.iter().collect()
    } else {
        gpus.iter()
            .filter(|g| cfg.alert_hosts.iter().any(|h| h == &g.host))
            .collect()
    };
    if tracked.is_empty() {
        return Ok(false);
    }
    let max_util = tracked
        .iter()
        .map(|g| g.util_pct)
        .fold(0.0_f64, f64::max);
    if max_util >= cfg.idle_util_threshold_pct {
        let _ = delete_meta(conn, "gpu_idle_since");
        return Ok(false);
    }

    let now = Utc::now();
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let since_dt = match get_meta(conn, "gpu_idle_since")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
    {
        Some(dt) => dt,
        None => {
            set_meta(conn, "gpu_idle_since", &now_s)?;
            return Ok(false);
        }
    };

    let idle_mins = (now - since_dt).num_minutes();
    if idle_mins < cfg.idle_alert_mins as i64 {
        return Ok(false);
    }

    // Respect cooldown between alerts
    if let Some(last_dt) = get_meta(conn, "gpu_idle_last_alert")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
    {
        if (now - last_dt).num_minutes() < cfg.idle_alert_cooldown_mins as i64 {
            return Ok(false);
        }
    }

    let host_summary: Vec<String> = tracked
        .iter()
        .map(|g| format!("{}:gpu{}={:.0}%", g.host, g.gpu_index, g.util_pct))
        .collect();
    let msg = format!(
        "Primary GPUs ({}) have been idle (<{:.0}% util, 0 hardware locks, 0 running durable jobs) for {}m while {} open work item(s) exist. Check `peerswarm item list`, `peerswarm resource status`, and `peerswarm peer health` to keep hardware fed.",
        host_summary.join(", "),
        cfg.idle_util_threshold_pct,
        idle_mins,
        open_items
    );

    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: "operator",
            to_target: "master",
            kind: "alert",
            priority: "high",
            subject: &format!("GPU idle alert: {}m idle ({} open items)", idle_mins, open_items),
            body: &msg,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    );
    set_meta(conn, "gpu_idle_last_alert", &now_s)?;
    let _ = log_event(conn, "telemetry.gpu_idle_alert", "operator", &msg, None);
    append_swarm_log(ws, "WARN", "gpu-idle", &msg);
    Ok(true)
}

pub fn sample_local_gpus(conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    let out = match Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
            "--format=csv,noheader,nounits",
        ])
        .output()
    {
        Ok(o) if o.status.success() => o,
        _ => return Ok(Vec::new()),
    };

    let now = now_iso();
    let text = String::from_utf8_lossy(&out.stdout);
    let mut records = Vec::new();
    for line in text.lines() {
        let parts: Vec<&str> = line.split(',').map(str::trim).collect();
        if parts.len() < 7 {
            continue;
        }
        let idx = parts[0].parse::<i64>().unwrap_or(0);
        let name = parts[1].to_string();
        let util = parts[2].parse::<f64>().unwrap_or(0.0);
        let mem_used = parts[3].parse::<i64>().unwrap_or(0);
        let mem_total = parts[4].parse::<i64>().unwrap_or(0);
        let temp = parts[5].parse::<f64>().unwrap_or(0.0);
        let power = parts[6].parse::<f64>().unwrap_or(0.0);

        conn.execute(
            "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
             VALUES ('local', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![idx, name, util, mem_used, mem_total, temp, power, now],
        )?;
        let id = conn.last_insert_rowid();
        records.push(GpuSnapshotRecord {
            id,
            host: "local".to_string(),
            gpu_index: idx,
            name,
            util_pct: util,
            mem_used_mb: mem_used,
            mem_total_mb: mem_total,
            temp_c: temp,
            power_w: power,
            created_at: now.clone(),
        });
    }

    // Retain 7 days of GPU snapshots
    let cutoff = (Utc::now() - ChronoDuration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "DELETE FROM gpu_snapshots WHERE created_at < ?1",
        params![cutoff],
    );

    Ok(records)
}

pub fn latest_gpus(conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    let mut stmt = conn.prepare(
        "SELECT g.id, g.host, g.gpu_index, g.name, g.util_pct, g.mem_used_mb, g.mem_total_mb,
                g.temp_c, g.power_w, g.created_at
         FROM gpu_snapshots g
         INNER JOIN (
             SELECT host, gpu_index, MAX(id) AS max_id
             FROM gpu_snapshots
             GROUP BY host, gpu_index
         ) latest ON g.id = latest.max_id
         ORDER BY g.host, g.gpu_index",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(GpuSnapshotRecord {
            id: r.get(0)?,
            host: r.get(1)?,
            gpu_index: r.get(2)?,
            name: r.get(3)?,
            util_pct: r.get(4)?,
            mem_used_mb: r.get(5)?,
            mem_total_mb: r.get(6)?,
            temp_c: r.get(7)?,
            power_w: r.get(8)?,
            created_at: r.get(9)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// Compute comprehensive subscription budget, pacing, GPU utilization, and scheduling advice.
pub fn compute_budget_report(ws: &Workspace, conn: &Connection) -> Result<BudgetReport> {
    let now = Utc::now();
    let t_1h = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_24h = (now - ChronoDuration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_7d = (now - ChronoDuration::days(7)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let budget_cfg = &ws.config.budget;
    let mut peer_summaries = Vec::new();
    let mut total_monthly_usd = 0.0;
    let mut recommendations = Vec::new();

    for (peer_id, peer_cfg) in &ws.config.peers {
        let (accounts, times): (Vec<_>, Vec<_>) = accounts_with_times(conn, peer_id)?.into_iter().unzip();
        let active_id = accounts
            .iter()
            .find(|a| a.is_active)
            .map(|a| a.account_id.clone())
            .unwrap_or_else(|| "default".to_string());

        let mut acc_views = Vec::new();
        let mut peer_plan_usd = 0.0;
        let mut peer_tok_1h = 0i64;
        let mut peer_tok_24h = 0i64;
        let mut peer_tok_7d = 0i64;

        for (acc, [weekly_at, five_hour_at, credits_at]) in accounts.iter().zip(times) {
            peer_plan_usd += acc.plan_usd;
            let tok_1h = sum_tokens(conn, peer_id, &acc.account_id, &t_1h, false)?;
            let tok_24h = sum_tokens(conn, peer_id, &acc.account_id, &t_24h, false)?;
            let tok_7d = sum_tokens(conn, peer_id, &acc.account_id, &t_7d, false)?;
            let sub_24h = sum_tokens(conn, peer_id, &acc.account_id, &t_24h, true)?;
            peer_tok_1h += tok_1h;
            peer_tok_24h += tok_24h;
            peer_tok_7d += tok_7d;

            let ideal_weekly = acc
                .weekly_resets_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| {
                    let secs_left = (dt.with_timezone(&Utc) - now).num_seconds().max(0) as f64;
                    (secs_left / (7.0 * 86400.0) * 100.0).clamp(0.0, 100.0)
                });
            let pace_delta = match (acc.weekly_remaining_pct, ideal_weekly) {
                (Some(actual), Some(ideal)) => Some(((actual - ideal) * 10.0).round() / 10.0),
                _ => None,
            };

            let empirical = estimate_tokens_per_pct(conn, peer_id, &acc.account_id)?;
            let est_hours_left = match (acc.weekly_remaining_pct, empirical, tok_24h) {
                (Some(rem), Some(tpp), t24) if t24 > 0 && tpp > 0.0 => {
                    let tok_per_hr = t24 as f64 / 24.0;
                    Some(((rem * tpp) / tok_per_hr * 10.0).round() / 10.0)
                }
                _ => None,
            };

            let consuming_credits = is_account_consuming_credits(
                conn,
                peer_id,
                &acc.account_id,
                acc.weekly_remaining_pct,
                acc.credits_balance,
            );
            let is_exh = acc.exhausted && !account_past_reset(acc, now);
            acc_views.push(AccountBudgetView {
                peer_id: peer_id.clone(),
                account_id: acc.account_id.clone(),
                plan_usd: acc.plan_usd,
                is_active: acc.is_active,
                five_hour_remaining_pct: acc.five_hour_remaining_pct,
                five_hour_resets_at: acc.five_hour_resets_at.clone(),
                weekly_remaining_pct: acc.weekly_remaining_pct,
                weekly_resets_at: acc.weekly_resets_at.clone(),
                ideal_weekly_remaining_pct: ideal_weekly.map(|v| (v * 10.0).round() / 10.0),
                pace_delta_pct: pace_delta,
                secondary_pool_remaining_pct: acc.secondary_pool_remaining_pct,
                credits_balance: acc.credits_balance,
                consuming_credits,
                budget_state: "healthy".to_string(),
                exhausted: is_exh,
                exhausted_at: acc.exhausted_at.clone(),
                last_checked_at: acc.last_checked_at.clone(),
                weekly_observed_at: weekly_at,
                five_hour_observed_at: five_hour_at,
                credits_observed_at: credits_at,
                source: acc.source.clone(),
                tokens_1h: tok_1h,
                tokens_24h: tok_24h,
                tokens_7d: tok_7d,
                subagent_tokens_24h: sub_24h,
                empirical_tokens_per_pct: empirical,
                est_hours_left,
            });
        }

        total_monthly_usd += peer_plan_usd;

        // Multi-account headroom & routing calculation:
        // Moderate ONLY when the LAST available account drops <= moderate_below_pct!
        let active_acc = accounts.iter().find(|a| a.is_active);
        let active_eff_rem = active_acc.and_then(|a| effective_remaining(a, now));
        let active_exhausted = active_acc
            .map(|a| (a.exhausted && !account_past_reset(a, now)) || active_eff_rem.map(|r| r <= 0.5).unwrap_or(false))
            .unwrap_or(false);

        let standby_ready: Vec<&AccountRecord> = accounts
            .iter()
            .filter(|a| !a.is_active && is_standby_available(a, budget_cfg.failover_below_pct, now))
            .collect();
        let standby_above_mod = standby_ready.iter().any(|a| {
            effective_remaining(a, now)
                .map(|r| r > budget_cfg.moderate_below_pct)
                .unwrap_or(true) // unchecked standby assumed fresh ("try switch and see")
        });

        let (routing_status, routing_weight, routing_reason) = if active_exhausted {
            if !standby_ready.is_empty() {
                (
                    "FAILOVER_READY".to_string(),
                    1.0,
                    format!(
                        "{} exhausted; {} standby account(s) ready ({})",
                        active_id,
                        standby_ready.len(),
                        standby_ready
                            .iter()
                            .map(|a| a.account_id.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            } else {
                (
                    "EXHAUSTED".to_string(),
                    0.0,
                    "active quota exhausted and no standby account above reserve; wait for reset or run `peerswarm account recheck`"
                        .to_string(),
                )
            }
        } else if let Some(rem) = active_eff_rem {
            if rem <= budget_cfg.failover_below_pct && !standby_ready.is_empty() {
                (
                    "FAILOVER_READY".to_string(),
                    1.0,
                    format!(
                        "{} at {:.1}% left; auto-failover queued to {}",
                        active_id, rem, standby_ready[0].account_id
                    ),
                )
            } else if standby_above_mod {
                (
                    "FULL".to_string(),
                    1.0,
                    format!(
                        "{} at {:.1}% left; standby account available (no throttling needed)",
                        active_id, rem
                    ),
                )
            } else if rem <= budget_cfg.conserve_below_pct {
                (
                    "CONSERVE".to_string(),
                    0.25,
                    format!(
                        "last available account {} at {:.1}% <= {:.0}% conserve threshold",
                        active_id, rem, budget_cfg.conserve_below_pct
                    ),
                )
            } else if rem <= budget_cfg.moderate_below_pct {
                (
                    "MODERATE".to_string(),
                    0.5,
                    format!(
                        "last available account {} at {:.1}% <= {:.0}% moderate threshold",
                        active_id, rem, budget_cfg.moderate_below_pct
                    ),
                )
            } else {
                (
                    "FULL".to_string(),
                    1.0,
                    format!("{} healthy at {:.1}% remaining", active_id, rem),
                )
            }
        } else {
            (
                "FULL".to_string(),
                1.0,
                format!("{} awaiting first /usage probe", active_id),
            )
        };

        // Aggregate remaining % across all accounts for this peer
        let mut known_w = 0.0;
        let mut known_sum = 0.0;
        for a in &accounts {
            let w = if a.plan_usd > 0.0 { a.plan_usd } else { 1.0 };
            if let Some(r) = effective_remaining(a, now) {
                known_sum += r * w;
                known_w += w;
            } else if a.exhausted && !account_past_reset(a, now) {
                known_w += w;
            }
        }
        let aggregate_remaining_pct = if known_w > 0.0 {
            Some(((known_sum / known_w) * 10.0).round() / 10.0)
        } else {
            None
        };

        // Finalize per-account `budget_state` now that peer `routing_status` is known (§9.1)
        for av in &mut acc_views {
            av.budget_state = compute_account_budget_state(
                av.consuming_credits,
                av.exhausted,
                av.weekly_remaining_pct,
                av.credits_balance,
                av.is_active && matches!(routing_status.as_str(), "MODERATE" | "CONSERVE"),
            )
            .to_string();
        }

        if matches!(routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED") {
            recommendations.push(format!(
                "{peer_id} ({}): {routing_status} — {routing_reason}",
                peer_cfg.vendor
            ));
        } else if routing_status == "FAILOVER_READY" {
            recommendations.push(format!(
                "{peer_id}: {routing_reason} (run `peerswarm account switch {peer_id}` or let auto-failover switch on idle)"
            ));
        }

        peer_summaries.push(PeerBudgetSummary {
            peer_id: peer_id.clone(),
            vendor: peer_cfg.vendor.clone(),
            cli: peer_cfg.cli.clone(),
            model: peer_cfg.model.clone(),
            active_account_id: active_id,
            total_plan_usd: peer_plan_usd,
            aggregate_remaining_pct,
            routing_status,
            routing_weight,
            execution_bias: crate::schedule::budget_execution_bias(routing_weight,
                acc_views.iter().find(|a| a.is_active).and_then(|a| a.pace_delta_pct), standby_ready.len()),
            standby_accounts_ready: standby_ready.len(),
            routing_reason,
            tokens_1h: peer_tok_1h,
            tokens_24h: peer_tok_24h,
            tokens_7d: peer_tok_7d,
            accounts: acc_views,
        });
    }

    // Cluster & throughput metrics (scope average to primary alert_hosts when configured
    // so idle build seeds do not dilute primary RTX compute utilization).
    let gpus = latest_gpus(conn)?;
    let primary_hosts = &ws.config.telemetry.alert_hosts;
    let primary_gpus: Vec<&GpuSnapshotRecord> = if !primary_hosts.is_empty()
        && gpus.iter().any(|g| primary_hosts.iter().any(|h| h == &g.host))
    {
        gpus.iter()
            .filter(|g| primary_hosts.iter().any(|h| h == &g.host))
            .collect()
    } else {
        gpus.iter().collect()
    };
    let gpu_avg_util_pct = if !primary_gpus.is_empty() {
        let avg = primary_gpus.iter().map(|g| g.util_pct).sum::<f64>() / primary_gpus.len() as f64;
        Some((avg * 10.0).round() / 10.0)
    } else {
        None
    };
    let gpu_1h_avg_util_pct: Option<f64> = if !primary_hosts.is_empty()
        && gpus.iter().any(|g| primary_hosts.iter().any(|h| h == &g.host))
    {
        let placeholders: String = (0..primary_hosts.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT AVG(util_pct) FROM gpu_snapshots WHERE created_at >= ?1 AND host IN ({placeholders})"
        );
        let mut vals: Vec<rusqlite::types::Value> = vec![rusqlite::types::Value::Text(t_1h.clone())];
        for h in primary_hosts {
            vals.push(rusqlite::types::Value::Text(h.clone()));
        }
        conn.query_row(&sql, rusqlite::params_from_iter(vals.iter()), |r| r.get(0))
            .ok()
            .flatten()
            .map(|v: f64| (v * 10.0).round() / 10.0)
    } else {
        conn.query_row(
            "SELECT AVG(util_pct) FROM gpu_snapshots WHERE created_at >= ?1",
            params![t_1h],
            |r| r.get(0),
        )
        .ok()
        .flatten()
        .map(|v: f64| (v * 10.0).round() / 10.0)
    };

    let effective_gpu_util = match (gpu_avg_util_pct, gpu_1h_avg_util_pct) {
        (Some(cur), Some(avg1h)) => Some(cur.max(avg1h)),
        (cur, avg1h) => cur.or(avg1h),
    };
    let gpu_feed_status = match effective_gpu_util {
        Some(u) if u >= 70.0 => "saturated".to_string(),
        Some(u) if u >= 25.0 => "moderate".to_string(),
        Some(_) => "underutilized".to_string(),
        None => "unknown".to_string(),
    };

    // WIP & merge queue pressure
    let mut wip_by_peer: BTreeMap<String, usize> = BTreeMap::new();
    let mut active_wip_items = 0usize;
    {
        let mut stmt = conn.prepare(
            "SELECT COALESCE(owner_peer, 'unassigned'), COUNT(*)
             FROM items WHERE status IN ('in_progress', 'review')
             GROUP BY COALESCE(owner_peer, 'unassigned')",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        for r in rows {
            let (owner, cnt) = r?;
            active_wip_items += cnt as usize;
            wip_by_peer.insert(owner, cnt as usize);
        }
    }

    let (pending_merges, oldest_merge_ts): (i64, Option<String>) = conn.query_row(
        "SELECT COUNT(*), MIN(created_at) FROM merges WHERE status IN ('pending', 'testing', 'approved')",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let oldest_pending_merge_mins = oldest_merge_ts
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| (now - dt.with_timezone(&Utc)).num_minutes().max(0));

    let total_hw_resources = ws.config.resources.definitions.len();
    let busy_hw_resources: i64 = conn
        .query_row(
            "SELECT COUNT(DISTINCT resource) FROM resource_allocations",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let (queued_hw_tickets, oldest_queued_hw_ts): (i64, Option<String>) = conn
        .query_row(
            "SELECT COUNT(*), MIN(created_at) FROM resource_tickets WHERE state = 'queued'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap_or((0, None));
    let oldest_queued_hw_mins = oldest_queued_hw_ts
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| (now - dt.with_timezone(&Utc)).num_minutes().max(0));
    let hw_queue_pressure = if queued_hw_tickets as usize >= budget_cfg.max_queued_hw_before_throttle
        || oldest_queued_hw_mins.unwrap_or(0) >= 45
    {
        "high".to_string()
    } else if queued_hw_tickets >= 2 || oldest_queued_hw_mins.unwrap_or(0) >= 20 {
        "elevated".to_string()
    } else {
        "low".to_string()
    };

    let rebase_risk = if pending_merges as usize >= budget_cfg.max_pending_merges_before_throttle
        || oldest_pending_merge_mins.unwrap_or(0) >= 180
    {
        "high".to_string()
    } else if pending_merges >= 3
        || wip_by_peer
            .values()
            .any(|&c| c > budget_cfg.max_concurrent_wip_per_peer)
    {
        "elevated".to_string()
    } else {
        "low".to_string()
    };

    if hw_queue_pressure == "high" {
        recommendations.push(format!(
            "Hardware/gate queue backlog HIGH: {} waiter(s) queued (oldest {}m) — avoid spawning more GPU/gate-bound tasks until the queue drains",
            queued_hw_tickets,
            oldest_queued_hw_mins.unwrap_or(0)
        ));
    }
    if rebase_risk == "high" {
        recommendations.push(format!(
            "Rebase risk HIGH: {} merges pending (oldest {}m) — prioritize landing/rebasing merges before opening more overlapping branches",
            pending_merges,
            oldest_pending_merge_mins.unwrap_or(0)
        ));
    }
    if gpu_feed_status == "underutilized" && queued_hw_tickets == 0 {
        recommendations.push(format!(
            "Local GPUs underutilized ({:.0}% avg) — schedule GPU-bound benchmarks, duels, or evaluations to keep hardware fed",
            gpu_1h_avg_util_pct.or(gpu_avg_util_pct).unwrap_or(0.0)
        ));
    }
    if recommendations.is_empty() {
        recommendations.push(
            "All vendors healthy and queues clear — keep full parallel throughput across peers"
                .to_string(),
        );
    }

    Ok(BudgetReport {
        generated_at: now_iso(),
        usage_probe_interval_secs: usage_probe_interval_secs(ws),
        total_monthly_usd,
        peers: peer_summaries,
        cluster: ClusterUtilization {
            gpus,
            gpu_avg_util_pct,
            gpu_1h_avg_util_pct,
            gpu_feed_status,
            active_wip_items,
            active_wip_by_peer: wip_by_peer,
            pending_merges: pending_merges as usize,
            oldest_pending_merge_mins,
            rebase_risk,
            busy_hw_resources: busy_hw_resources as usize,
            total_hw_resources,
            queued_hw_tickets: queued_hw_tickets as usize,
            oldest_queued_hw_mins,
            hw_queue_pressure,
        },
        recommendations,
    })
}

pub fn account_past_reset(acc: &AccountRecord, now: DateTime<Utc>) -> bool {
    let weekly_past = acc
        .weekly_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| now >= dt.with_timezone(&Utc))
        .unwrap_or(false);
    let fiveh_past = acc
        .five_hour_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| now >= dt.with_timezone(&Utc))
        .unwrap_or(false);
    // If only 5h was exhausted and 5h reset passed, or weekly reset passed
    if weekly_past {
        return true;
    }
    if fiveh_past && acc.weekly_remaining_pct.map(|w| w > 2.0).unwrap_or(true) {
        return true;
    }
    false
}

pub fn effective_remaining(acc: &AccountRecord, now: DateTime<Utc>) -> Option<f64> {
    if account_past_reset(acc, now) {
        return None; // stale reading from prior window; needs fresh check
    }
    match (acc.weekly_remaining_pct, acc.five_hour_remaining_pct) {
        (Some(w), Some(f)) => Some(w.min(f)),
        (Some(w), None) => Some(w),
        (None, Some(f)) => Some(f),
        (None, None) => None,
    }
}

pub fn is_standby_available(
    acc: &AccountRecord,
    failover_below_pct: f64,
    now: DateTime<Utc>,
) -> bool {
    if account_past_reset(acc, now) {
        return true;
    }
    if acc.exhausted {
        return false;
    }
    match effective_remaining(acc, now) {
        Some(rem) => rem > failover_below_pct,
        None => true, // never checked yet -> "try switch and see"
    }
}

fn sum_tokens(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    since_iso: &str,
    subagent_only: bool,
) -> Result<i64> {
    let sql = if subagent_only {
        "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), 0)
         FROM token_deltas
         WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3 AND is_subagent = 1"
    } else {
        "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), 0)
         FROM token_deltas
         WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3"
    };
    let val: i64 = conn.query_row(sql, params![peer_id, account_id, since_iso], |r| r.get(0))?;
    Ok(val)
}

/// Empirically estimate tokens consumed per 1% of weekly quota across the full current weekly
/// cycle (up to 7 days back to the last weekly reset jump), using monotonic net drop
/// `peak_older_pct - latest_pct` so ±1% `status_bar` vs `jsonl` rounding jitter never inflates
/// or zeroes the rate (§9.1).
pub(crate) fn estimate_tokens_per_pct(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<Option<f64>> {
    let since_7d = (Utc::now() - ChronoDuration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(
        "SELECT weekly_remaining_pct, created_at
         FROM usage_snapshots
         WHERE peer_id = ?1 AND account_id = ?2
           AND weekly_remaining_pct IS NOT NULL
           AND created_at >= ?3
         ORDER BY id DESC",
    )?;
    let rows: Vec<(f64, String)> = stmt
        .query_map(params![peer_id, account_id, since_7d], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .filter_map(|r| r.ok())
        .collect();
    if rows.len() < 2 {
        return Ok(None);
    }
    // Walk backward from newest until a weekly reset jump (`newer > older + 5.0`),
    // anchoring token summation at the peak snapshot timestamp (Review #43 N1).
    let latest_pct = rows[0].0;
    let latest_ts = rows[0].1.clone();
    let mut peak_older_pct = latest_pct;
    let mut peak_ts = rows[0].1.clone();
    for pair in rows.windows(2) {
        let newer = pair[0].0;
        let older = pair[1].0;
        if newer > older + 5.0 {
            break; // weekly reset boundary
        }
        if older >= peak_older_pct {
            peak_older_pct = older;
            peak_ts = pair[1].1.clone();
        }
    }
    let net_pct_drop = peak_older_pct - latest_pct;
    if net_pct_drop < 1.0 {
        return Ok(None);
    }
    let toks: i64 = conn.query_row(
        "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), 0)
         FROM token_deltas
         WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3 AND created_at <= ?4",
        params![peer_id, account_id, peak_ts, latest_ts],
        |r| r.get(0),
    )?;
    if toks <= 0 {
        return Ok(None);
    }
    Ok(Some((toks as f64 / net_pct_drop).round()))
}

pub fn fmt_opt_pct(v: Option<f64>) -> String {
    v.map(|x| format!("{x:.1}%")).unwrap_or_else(|| "-".to_string())
}

pub fn fmt_tokens(n: i64) -> String {
    if n >= 1_000_000_000 {
        format!("{:.2}B", n as f64 / 1e9)
    } else if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1e6)
    } else if n >= 1_000 {
        format!("{:.1}K", n as f64 / 1e3)
    } else {
        format!("{n}")
    }
}

/// Manually mark an account's quota (useful for testing or operator override).
pub fn set_account_quota(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    weekly_remaining_pct: Option<f64>,
    five_hour_remaining_pct: Option<f64>,
    weekly_resets_at: Option<String>,
) -> Result<()> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
        params![peer_id, account_id],
        |r| r.get(0),
    )?;
    if exists == 0 {
        bail!("unknown account '{account_id}' for peer '{peer_id}'");
    }
    record_usage_snapshot(
        conn,
        peer_id,
        account_id,
        &ParsedUsage {
            five_hour_remaining_pct,
            weekly_remaining_pct,
            weekly_resets_at,
            source: "manual".to_string(),
            ..Default::default()
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_subagent(
    conn: &Connection,
    id: &str,
    peer_id: &str,
    parent_session_id: &str,
    name: &str,
    role: &str,
    model: &str,
    brief: Option<&str>,
    worktree_path: Option<&str>,
    status: &str,
    ts: &str,
    add_tokens: i64,
    source_path: Option<&str>,
) -> Result<()> {
    let stale_cutoff = (Utc::now() - ChronoDuration::minutes(10))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let effective_status = if status == "running" && ts < stale_cutoff.as_str() {
        "completed"
    } else {
        status
    };
    let ended_at = if matches!(effective_status, "completed" | "failed") {
        Some(ts)
    } else {
        None
    };
    conn.execute(
        "INSERT INTO subagents
            (id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
             status, started_at, last_seen_at, ended_at, total_tokens, source_path)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13)
         ON CONFLICT(id) DO UPDATE SET
           name = CASE WHEN excluded.name != '' AND subagents.name = '' THEN excluded.name ELSE subagents.name END,
           role = CASE WHEN excluded.role != '' AND (subagents.role = '' OR subagents.role = 'subagent') THEN excluded.role ELSE subagents.role END,
           model = CASE WHEN excluded.model != '' THEN excluded.model ELSE subagents.model END,
           brief = CASE WHEN excluded.brief != '' AND subagents.brief = '' THEN excluded.brief ELSE subagents.brief END,
           worktree_path = COALESCE(excluded.worktree_path, subagents.worktree_path),
           status = CASE WHEN subagents.status = 'completed' AND excluded.last_seen_at <= subagents.last_seen_at THEN 'completed' ELSE excluded.status END,
           last_seen_at = CASE WHEN excluded.last_seen_at > subagents.last_seen_at THEN excluded.last_seen_at ELSE subagents.last_seen_at END,
           ended_at = COALESCE(excluded.ended_at, subagents.ended_at),
           total_tokens = subagents.total_tokens + excluded.total_tokens",
        params![
            id,
            peer_id,
            parent_session_id,
            name,
            role,
            model,
            brief.unwrap_or(""),
            worktree_path,
            effective_status,
            ts,
            ended_at,
            add_tokens,
            source_path,
        ],
    )?;
    Ok(())
}

/// List recent & active subagents tracked from JSONL tailing. Marks subagents idle >10m without
/// updates as `idle`/`completed` dynamically so counts stay realistic.
pub fn list_subagents(
    conn: &Connection,
    peer_filter: Option<&str>,
    limit: i64,
) -> Result<Vec<SubagentRecord>> {
    // Auto-age stale "running" subagents whose JSONL hasn't moved in 10 minutes
    let stale_cutoff = (Utc::now() - ChronoDuration::minutes(10))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "UPDATE subagents SET status = 'completed', ended_at = COALESCE(ended_at, last_seen_at)
         WHERE status = 'running' AND last_seen_at < ?1",
        params![stale_cutoff],
    );

    let sql = if peer_filter.is_some() {
        "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                status, started_at, last_seen_at, ended_at, total_tokens, source_path
         FROM subagents WHERE peer_id = ?1
         ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, last_seen_at DESC
         LIMIT ?2"
    } else {
        "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                status, started_at, last_seen_at, ended_at, total_tokens, source_path
         FROM subagents
         ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, last_seen_at DESC
         LIMIT ?1"
    };
    let mut stmt = conn.prepare(sql)?;
    let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<SubagentRecord> {
        Ok(SubagentRecord {
            id: r.get(0)?,
            peer_id: r.get(1)?,
            parent_session_id: r.get(2)?,
            name: r.get(3)?,
            role: r.get(4)?,
            model: r.get(5)?,
            brief: r.get(6)?,
            worktree_path: r.get(7)?,
            status: r.get(8)?,
            started_at: r.get(9)?,
            last_seen_at: r.get(10)?,
            ended_at: r.get(11)?,
            total_tokens: r.get(12)?,
            source_path: r.get(13)?,
        })
    };
    let mut out = Vec::new();
    if let Some(p) = peer_filter {
        for r in stmt.query_map(params![p, limit], map_row)? {
            out.push(r?);
        }
    } else {
        for r in stmt.query_map(params![limit], map_row)? {
            out.push(r?);
        }
    }
    Ok(out)
}

pub fn get_subagent(conn: &Connection, id: &str) -> Result<SubagentRecord> {
    conn.query_row(
        "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                status, started_at, last_seen_at, ended_at, total_tokens, source_path
         FROM subagents WHERE id = ?1",
        params![id],
        |r| {
            Ok(SubagentRecord {
                id: r.get(0)?,
                peer_id: r.get(1)?,
                parent_session_id: r.get(2)?,
                name: r.get(3)?,
                role: r.get(4)?,
                model: r.get(5)?,
                brief: r.get(6)?,
                worktree_path: r.get(7)?,
                status: r.get(8)?,
                started_at: r.get(9)?,
                last_seen_at: r.get(10)?,
                ended_at: r.get(11)?,
                total_tokens: r.get(12)?,
                source_path: r.get(13)?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("subagent '{id}' not found"))
}

/// Return all running subagents for a peer plus the last `finished_limit` non-running subagents (§5.1).
pub fn list_peer_subagents(
    conn: &Connection,
    peer_id: &str,
    finished_limit: i64,
) -> Result<Vec<SubagentRecord>> {
    let stale_cutoff = (Utc::now() - ChronoDuration::minutes(10))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "UPDATE subagents SET status = 'completed', ended_at = COALESCE(ended_at, last_seen_at)
         WHERE status = 'running' AND last_seen_at < ?1",
        params![stale_cutoff],
    );

    let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<SubagentRecord> {
        Ok(SubagentRecord {
            id: r.get(0)?,
            peer_id: r.get(1)?,
            parent_session_id: r.get(2)?,
            name: r.get(3)?,
            role: r.get(4)?,
            model: r.get(5)?,
            brief: r.get(6)?,
            worktree_path: r.get(7)?,
            status: r.get(8)?,
            started_at: r.get(9)?,
            last_seen_at: r.get(10)?,
            ended_at: r.get(11)?,
            total_tokens: r.get(12)?,
            source_path: r.get(13)?,
        })
    };

    let mut out = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                    status, started_at, last_seen_at, ended_at, total_tokens, source_path
             FROM subagents WHERE peer_id = ?1 AND status = 'running'
             ORDER BY last_seen_at DESC",
        )?;
        for r in stmt.query_map(params![peer_id], map_row)? {
            out.push(r?);
        }
    }
    {
        let mut stmt = conn.prepare(
            "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                    status, started_at, last_seen_at, ended_at, total_tokens, source_path
             FROM subagents WHERE peer_id = ?1 AND status != 'running'
             ORDER BY last_seen_at DESC LIMIT ?2",
        )?;
        for r in stmt.query_map(params![peer_id, finished_limit.max(1)], map_row)? {
            out.push(r?);
        }
    }
    Ok(out)
}

fn truncate_brief(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...\n[truncated]", &s[..end])
}

fn first_line_title(s: &str, max_chars: usize) -> String {
    let line = s
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("subagent");
    line.chars().take(max_chars).collect()
}

// ---------------------------------------------------------------------------
// Budget Notices & Hysteresis-Guarded Transition Evaluator (§9)
// ---------------------------------------------------------------------------

const CREDITS_DROP_THRESHOLD: f64 = 0.5;
const CREDITS_REARM_WEEKLY_PCT: f64 = 5.0;
const CREDITS_REARM_UNCHANGED_SECS: i64 = 1800; // 30 min
const THROTTLED_REARM_PCT: f64 = 25.0;
const EXHAUSTED_REARM_PCT: f64 = 5.0;

#[derive(Debug, Clone)]
struct BudgetNoticeStateRow {
    initialized: bool,
    credits_active: bool,
    credits_last_drop_at: Option<String>,
    credits_last_seen_balance: Option<f64>,
    throttled_active: bool,
    exhausted_active: bool,
    last_active_account: Option<String>,
    primary_account: Option<String>,
}

fn load_budget_notice_state(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<Option<BudgetNoticeStateRow>> {
    conn.query_row(
        "SELECT initialized, credits_active, credits_last_drop_at, credits_last_seen_balance,
                throttled_active, exhausted_active, last_active_account, primary_account
         FROM budget_notice_state
         WHERE peer_id = ?1 AND account_id = ?2",
        params![peer_id, account_id],
        |r| {
            Ok(BudgetNoticeStateRow {
                initialized: r.get::<_, i64>(0)? != 0,
                credits_active: r.get::<_, i64>(1)? != 0,
                credits_last_drop_at: r.get(2)?,
                credits_last_seen_balance: r.get(3)?,
                throttled_active: r.get::<_, i64>(4)? != 0,
                exhausted_active: r.get::<_, i64>(5)? != 0,
                last_active_account: r.get(6)?,
                primary_account: r.get(7)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

fn save_budget_notice_state(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    st: &BudgetNoticeStateRow,
) -> Result<()> {
    conn.execute(
        "INSERT INTO budget_notice_state (
            peer_id, account_id, initialized, credits_active, credits_last_drop_at,
            credits_last_seen_balance, throttled_active, exhausted_active,
            last_active_account, primary_account, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(peer_id, account_id) DO UPDATE SET
           initialized = excluded.initialized,
           credits_active = excluded.credits_active,
           credits_last_drop_at = excluded.credits_last_drop_at,
           credits_last_seen_balance = excluded.credits_last_seen_balance,
           throttled_active = excluded.throttled_active,
           exhausted_active = excluded.exhausted_active,
           last_active_account = excluded.last_active_account,
           primary_account = excluded.primary_account,
           updated_at = excluded.updated_at",
        params![
            peer_id,
            account_id,
            if st.initialized { 1 } else { 0 },
            if st.credits_active { 1 } else { 0 },
            st.credits_last_drop_at,
            st.credits_last_seen_balance,
            if st.throttled_active { 1 } else { 0 },
            if st.exhausted_active { 1 } else { 0 },
            st.last_active_account,
            st.primary_account,
            now_iso(),
        ],
    )?;
    Ok(())
}

fn is_account_consuming_credits(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    weekly_remaining_pct: Option<f64>,
    credits_balance: Option<f64>,
) -> bool {
    // Review #43 I2: once paid credits drain to <= 0.0 (or are absent), the account is NO LONGER
    // consuming credits — it transitions to `exhausted` when subscription quota is 0%.
    let has_usable_credits = credits_balance.map(|c| c > 0.0).unwrap_or(false);
    if !has_usable_credits {
        return false;
    }
    if weekly_remaining_pct.map(|r| r <= 0.0).unwrap_or(false) {
        return true;
    }
    load_budget_notice_state(conn, peer_id, account_id)
        .ok()
        .flatten()
        .map(|st| st.credits_active)
        .unwrap_or(false)
}

fn compute_account_budget_state(
    consuming_credits: bool,
    exhausted: bool,
    weekly_remaining_pct: Option<f64>,
    credits_balance: Option<f64>,
    is_throttled: bool,
) -> &'static str {
    if consuming_credits {
        "consuming_credits"
    } else if exhausted
        || (weekly_remaining_pct.map(|r| r <= 0.0).unwrap_or(false)
            && credits_balance.unwrap_or(0.0) <= 0.0)
    {
        "exhausted"
    } else if is_throttled {
        "throttled"
    } else {
        "healthy"
    }
}

fn title_case_peer(peer_id: &str) -> String {
    let mut chars = peer_id.chars();
    match chars.next() {
        Some(c) => c.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn fmt_credits_comma(v: f64) -> String {
    let rounded = v.round() as i64;
    let s = rounded.to_string();
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len() + 4);
    for (i, &b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i) % 3 == 0 && b != b'-' {
            out.push(',');
        }
        out.push(b as char);
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn insert_budget_notice_tx(
    conn: &Connection,
    severity: &str,
    peer_id: &str,
    vendor: &str,
    account: &str,
    transition: &str,
    old_state: &str,
    new_state: &str,
    title: &str,
    body: &str,
    details: serde_json::Value,
) -> Result<OperatorNoticeRecord> {
    let url = format!("/#budget/{peer_id}");
    let created_at = now_iso();
    let details_str = details.to_string();
    conn.execute(
        "INSERT INTO operator_notices (
            kind, severity, peer_id, vendor, account, transition,
            old_state, new_state, title, body, url, details_json, created_at, read_at
         ) VALUES ('budget_notice', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, NULL)",
        params![
            severity,
            peer_id,
            vendor,
            account,
            transition,
            old_state,
            new_state,
            title,
            body,
            url,
            details_str,
            created_at,
        ],
    )?;
    let id = conn.last_insert_rowid();

    let _ = crate::db::log_event(
        conn,
        &format!("budget.notice.{transition}"),
        "system",
        title,
        Some(&details),
    );

    Ok(OperatorNoticeRecord {
        id,
        kind: "budget_notice".to_string(),
        severity: severity.to_string(),
        peer_id: peer_id.to_string(),
        vendor: vendor.to_string(),
        account: account.to_string(),
        transition: transition.to_string(),
        old_state: old_state.to_string(),
        new_state: new_state.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url,
        details,
        created_at,
        read_at: None,
    })
}

fn notify_budget_notice_async(ws: &Workspace, conn: &Connection, rec: &OperatorNoticeRecord) {
    let has_subs: bool = conn
        .query_row("SELECT COUNT(*) FROM push_subscriptions", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        > 0;
    if has_subs {
        crate::push::notify_async(
            ws,
            rec.title.clone(),
            rec.body.clone(),
            rec.url.clone(),
            format!("peerswarm-budget-{}-{}", rec.peer_id, rec.transition),
            None,
        );
    }
}

/// Emit a `failover` or `failover_return` operator notice when automatic failover switches accounts (§9.2).
pub fn emit_failover_notice(
    ws: &Workspace,
    conn: &Connection,
    sw: &crate::accounts::AccountSwitchOutcome,
) -> Result<Option<OperatorNoticeRecord>> {
    if sw.from_account == sw.to_account {
        return Ok(None);
    }
    let peer_cfg = ws.config.peers.get(&sw.peer_id);
    let vendor = peer_cfg
        .map(|p| p.vendor.as_str())
        .unwrap_or("");
    let primary_acc = peer_cfg
        .and_then(|p| p.effective_accounts().first().map(|a| a.id.clone()))
        .unwrap_or_else(|| "default".to_string());

    let is_return = sw.to_account == primary_acc;
    let transition = if is_return {
        "failover_return"
    } else {
        "failover"
    };
    let peer_title = title_case_peer(&sw.peer_id);
    let title = if is_return {
        format!("{peer_title} returned to primary account '{}'", sw.to_account)
    } else {
        format!("{peer_title} failed over to '{}'", sw.to_account)
    };
    let body = format!(
        "Switched {} from '{}' to '{}': {}",
        peer_title, sw.from_account, sw.to_account, sw.reason
    );
    let details = serde_json::json!({
        "from_account": sw.from_account,
        "to_account": sw.to_account,
        "primary_account": primary_acc,
        "reason": sw.reason,
    });

    // Review #43 N2: Commit peer state + notice row atomically inside one SQLite savepoint,
    // and dispatch Web Push only after commit.
    conn.execute_batch("SAVEPOINT failover_notice")?;
    let tx_res = (|| -> Result<OperatorNoticeRecord> {
        let mut peer_st = load_budget_notice_state(conn, &sw.peer_id, "__peer__")?.unwrap_or(
            BudgetNoticeStateRow {
                initialized: true,
                credits_active: false,
                credits_last_drop_at: None,
                credits_last_seen_balance: None,
                throttled_active: false,
                exhausted_active: false,
                last_active_account: Some(sw.to_account.clone()),
                primary_account: Some(primary_acc.clone()),
            },
        );
        peer_st.initialized = true;
        peer_st.last_active_account = Some(sw.to_account.clone());
        peer_st.primary_account = Some(primary_acc);
        save_budget_notice_state(conn, &sw.peer_id, "__peer__", &peer_st)?;

        insert_budget_notice_tx(
            conn,
            "info",
            &sw.peer_id,
            vendor,
            &sw.to_account,
            transition,
            &sw.from_account,
            &sw.to_account,
            &title,
            &body,
            details,
        )
    })();
    let rec = match tx_res {
        Ok(r) => {
            conn.execute_batch("RELEASE SAVEPOINT failover_notice")?;
            r
        }
        Err(e) => {
            let _ = conn.execute_batch(
                "ROLLBACK TO SAVEPOINT failover_notice; RELEASE SAVEPOINT failover_notice;",
            );
            return Err(e);
        }
    };
    notify_budget_notice_async(ws, conn, &rec);
    Ok(Some(rec))
}

/// Evaluate all budget/account state transitions with hysteresis and emit de-duplicated
/// `operator_notices` (never firing on the first-ever baseline observation, §9.2).
pub fn evaluate_budget_notices(
    ws: &Workspace,
    conn: &Connection,
) -> Result<Vec<OperatorNoticeRecord>> {
    let report = compute_budget_report(ws, conn)?;
    let now = Utc::now();
    let now_str = now_iso();
    let mut emitted = Vec::new();

    for peer in &report.peers {
        let peer_cfg = ws.config.peers.get(&peer.peer_id);
        let primary_acc = peer_cfg
            .and_then(|p| p.effective_accounts().first().map(|a| a.id.clone()))
            .unwrap_or_else(|| "default".to_string());
        let peer_title = title_case_peer(&peer.peer_id);
        // Include health status as notice context only; it must not decide
        // whether a quota transition has occurred.
        let peer_status: String = conn.query_row("SELECT status FROM peers WHERE id=?1",
            params![peer.peer_id], |r| r.get(0)).unwrap_or_default();

        // Track peer-level active account for baseline seeding
        let mut peer_st = load_budget_notice_state(conn, &peer.peer_id, "__peer__")?.unwrap_or(
            BudgetNoticeStateRow {
                initialized: false,
                credits_active: false,
                credits_last_drop_at: None,
                credits_last_seen_balance: None,
                throttled_active: false,
                exhausted_active: false,
                last_active_account: Some(peer.active_account_id.clone()),
                primary_account: Some(primary_acc.clone()),
            },
        );
        if !peer_st.initialized {
            peer_st.initialized = true;
            peer_st.last_active_account = Some(peer.active_account_id.clone());
            peer_st.primary_account = Some(primary_acc.clone());
            save_budget_notice_state(conn, &peer.peer_id, "__peer__", &peer_st)?;
        }

        for acc in &peer.accounts {
            let eff_rem = match (acc.weekly_remaining_pct, acc.five_hour_remaining_pct) {
                (Some(w), Some(h)) => Some(w.min(h)),
                (Some(w), None) => Some(w),
                (None, Some(h)) => Some(h),
                (None, None) => None,
            };
            let sub_zero_with_credits = acc
                .weekly_remaining_pct
                .map(|r| r <= 0.0)
                .unwrap_or(false)
                && acc.credits_balance.map(|c| c > 0.0).unwrap_or(false);
            let is_throttled_now = acc.is_active
                && matches!(peer.routing_status.as_str(), "MODERATE" | "CONSERVE");
            // Pane classification is a health signal, not provider usage evidence.
            let is_exhausted_raw = acc.exhausted || eff_rem.map(|r| r <= 0.0).unwrap_or(false);

            let Some(mut st) = load_budget_notice_state(conn, &peer.peer_id, &acc.account_id)? else {
                // First-ever baseline observation: seed state silently, emit ZERO notices!
                let init_credits = sub_zero_with_credits;
                let init_exhausted = !init_credits && is_exhausted_raw;
                let baseline = BudgetNoticeStateRow {
                    initialized: true,
                    credits_active: init_credits,
                    credits_last_drop_at: if init_credits {
                        Some(now_str.clone())
                    } else {
                        None
                    },
                    credits_last_seen_balance: acc.credits_balance,
                    throttled_active: is_throttled_now,
                    exhausted_active: init_exhausted,
                    last_active_account: Some(peer.active_account_id.clone()),
                    primary_account: Some(primary_acc.clone()),
                };
                save_budget_notice_state(conn, &peer.peer_id, &acc.account_id, &baseline)?;
                continue;
            };

            let prev_budget_state = if st.credits_active {
                "consuming_credits"
            } else if st.exhausted_active {
                "exhausted"
            } else if st.throttled_active {
                "throttled"
            } else {
                "healthy"
            };

            // Review #43 N2: Wrap notice INSERT(s) + state persistence in one atomic SQLite savepoint
            // per account; dispatch Web Push only after commit.
            conn.execute_batch("SAVEPOINT acct_budget_notice")?;
            let acct_res = (|| -> Result<Vec<OperatorNoticeRecord>> {
                let mut acct_emitted = Vec::new();

                // 1. `credits_started` transition + hysteresis
                let has_usable_credits = acc.credits_balance.map(|c| c > 0.0).unwrap_or(false);
                let credits_dropped = match (st.credits_last_seen_balance, acc.credits_balance) {
                    (Some(prev), Some(cur)) => (prev - cur) >= CREDITS_DROP_THRESHOLD,
                    _ => false,
                };
                if !st.credits_active {
                    if (credits_dropped && has_usable_credits) || sub_zero_with_credits {
                        st.credits_active = true;
                        st.credits_last_drop_at = Some(now_str.clone());
                        let prev_bal = st.credits_last_seen_balance;
                        if acc.credits_balance.is_some() {
                            st.credits_last_seen_balance = acc.credits_balance;
                        }
                        let title = format!("{peer_title} started consuming paid credits");
                        let body = if sub_zero_with_credits {
                            format!(
                                "Weekly subscription quota hit 0%; drawing from {} credits balance.",
                                fmt_credits_comma(acc.credits_balance.unwrap_or(0.0))
                            )
                        } else {
                            format!(
                                "Credits balance dropped from {} to {} ({:.1} consumed).",
                                fmt_credits_comma(prev_bal.unwrap_or(0.0)),
                                fmt_credits_comma(acc.credits_balance.unwrap_or(0.0)),
                                prev_bal.unwrap_or(0.0) - acc.credits_balance.unwrap_or(0.0)
                            )
                        };
                        let details = serde_json::json!({
                            "weekly_remaining_pct": acc.weekly_remaining_pct,
                            "credits_balance": acc.credits_balance,
                            "prev_credits_balance": prev_bal,
                        });
                        let rec = insert_budget_notice_tx(
                            conn,
                            "warn",
                            &peer.peer_id,
                            &peer.vendor,
                            &acc.account_id,
                            "credits_started",
                            prev_budget_state,
                            "consuming_credits",
                            &title,
                            &body,
                            details,
                        )?;
                        acct_emitted.push(rec);
                    } else if let Some(cur) = acc.credits_balance {
                        // Maintain high-water mark against minor <0.5 noise while tracking top-ups
                        match st.credits_last_seen_balance {
                            None => st.credits_last_seen_balance = Some(cur),
                            Some(prev) if cur > prev => st.credits_last_seen_balance = Some(cur),
                            _ => {}
                        }
                    }
                } else {
                    // Currently consuming credits: refresh drop timestamp if still dropping
                    if credits_dropped {
                        st.credits_last_drop_at = Some(now_str.clone());
                        st.credits_last_seen_balance = acc.credits_balance;
                    } else if let Some(cur) = acc.credits_balance {
                        if st.credits_last_seen_balance.map(|p| cur > p).unwrap_or(true) {
                            st.credits_last_seen_balance = Some(cur);
                        }
                    }
                    // Review #43 I2: if paid credits drain to <= 0.0 (no usable credits left),
                    // exit consuming_credits immediately so `exhausted` fires below!
                    let weekly_recovered = acc
                        .weekly_remaining_pct
                        .map(|r| r >= CREDITS_REARM_WEEKLY_PCT)
                        .unwrap_or(false);
                    let unchanged_30m = st
                        .credits_last_drop_at
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| (now - dt.with_timezone(&Utc)).num_seconds() >= CREDITS_REARM_UNCHANGED_SECS)
                        .unwrap_or(true);
                    if !has_usable_credits || (weekly_recovered && unchanged_30m && !credits_dropped) {
                        st.credits_active = false;
                    }
                }

                // 2. `throttled` transition + hysteresis (>25% re-arm)
                if !st.throttled_active {
                    if is_throttled_now {
                        st.throttled_active = true;
                        let title = format!(
                            "{peer_title} entered {} throttling",
                            peer.routing_status
                        );
                        let body = format!(
                            "Account '{}' is at {} remaining with no standby account available ({}).",
                            acc.account_id,
                            fmt_opt_pct(eff_rem),
                            peer.routing_reason
                        );
                        let details = serde_json::json!({
                            "routing_status": peer.routing_status,
                            "effective_remaining_pct": eff_rem,
                            "weekly_remaining_pct": acc.weekly_remaining_pct,
                            "five_hour_remaining_pct": acc.five_hour_remaining_pct,
                        });
                        let rec = insert_budget_notice_tx(
                            conn,
                            "warn",
                            &peer.peer_id,
                            &peer.vendor,
                            &acc.account_id,
                            "throttled",
                            prev_budget_state,
                            "throttled",
                            &title,
                            &body,
                            details,
                        )?;
                        acct_emitted.push(rec);
                    }
                } else {
                    // Re-arm ONLY when remaining > 25.0% (or weekly reset pushed weekly > 25.0%)
                    let recovered = eff_rem.map(|r| r > THROTTLED_REARM_PCT).unwrap_or(false)
                        || (acc
                            .weekly_remaining_pct
                            .map(|r| r > THROTTLED_REARM_PCT)
                            .unwrap_or(false)
                            && !is_throttled_now);
                    if recovered {
                        st.throttled_active = false;
                    }
                }

                // 3. `exhausted` transition + hysteresis (!exhausted && remaining > 5.0% re-arm)
                let is_exhausted_now = !st.credits_active && !sub_zero_with_credits && is_exhausted_raw;
                if !st.exhausted_active {
                    if is_exhausted_now {
                        st.exhausted_active = true;
                        let title = format!("{peer_title} account '{}' exhausted", acc.account_id);
                        let body = format!(
                            "Account '{}' has no remaining subscription quota or paid credits (weekly {}, 5h {}).",
                            acc.account_id,
                            fmt_opt_pct(acc.weekly_remaining_pct),
                            fmt_opt_pct(acc.five_hour_remaining_pct)
                        );
                        let details = serde_json::json!({
                            "weekly_remaining_pct": acc.weekly_remaining_pct,
                            "five_hour_remaining_pct": acc.five_hour_remaining_pct,
                            "credits_balance": acc.credits_balance,
                            "peer_status": peer_status,
                        });
                        let rec = insert_budget_notice_tx(
                            conn,
                            "crit",
                            &peer.peer_id,
                            &peer.vendor,
                            &acc.account_id,
                            "exhausted",
                            prev_budget_state,
                            "exhausted",
                            &title,
                            &body,
                            details,
                        )?;
                        acct_emitted.push(rec);
                    }
                } else {
                    let recovered = !is_exhausted_raw
                        && eff_rem.map(|r| r > EXHAUSTED_REARM_PCT).unwrap_or(false);
                    if recovered {
                        st.exhausted_active = false;
                    }
                }

                st.last_active_account = Some(peer.active_account_id.clone());
                st.primary_account = Some(primary_acc.clone());
                save_budget_notice_state(conn, &peer.peer_id, &acc.account_id, &st)?;
                Ok(acct_emitted)
            })();
            match acct_res {
                Ok(recs) => {
                    conn.execute_batch("RELEASE SAVEPOINT acct_budget_notice")?;
                    for rec in recs {
                        notify_budget_notice_async(ws, conn, &rec);
                        emitted.push(rec);
                    }
                }
                Err(e) => {
                    let _ = conn.execute_batch(
                        "ROLLBACK TO SAVEPOINT acct_budget_notice; RELEASE SAVEPOINT acct_budget_notice;",
                    );
                    return Err(e);
                }
            }
        }
    }

    Ok(emitted)
}

pub fn list_operator_notices(conn: &Connection, limit: i64) -> Result<Vec<OperatorNoticeRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, severity, peer_id, vendor, account, transition,
                old_state, new_state, title, body, url, details_json, created_at, read_at
         FROM operator_notices
         ORDER BY id DESC
         LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit.max(1)], |r| {
        let details_raw: Option<String> = r.get(12)?;
        let details: serde_json::Value = details_raw
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| serde_json::json!({}));
        Ok(OperatorNoticeRecord {
            id: r.get(0)?,
            kind: r.get(1)?,
            severity: r.get(2)?,
            peer_id: r.get(3)?,
            vendor: r.get(4)?,
            account: r.get(5)?,
            transition: r.get(6)?,
            old_state: r.get(7)?,
            new_state: r.get(8)?,
            title: r.get(9)?,
            body: r.get(10)?,
            url: r.get(11)?,
            details,
            created_at: r.get(13)?,
            read_at: r.get(14)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn mark_notices_read_up_to(conn: &Connection, up_to_id: i64) -> Result<(usize, String)> {
    let at = now_iso();
    let changed = conn.execute(
        "UPDATE operator_notices SET read_at = ?1 WHERE id <= ?2 AND read_at IS NULL",
        params![at, up_to_id],
    )?;
    Ok((changed, at))
}

pub fn mark_notice_read(conn: &Connection, notice_id: i64) -> Result<(usize, String)> {
    let at = now_iso();
    let changed = conn.execute(
        "UPDATE operator_notices SET read_at = ?1 WHERE id = ?2 AND read_at IS NULL",
        params![at, notice_id],
    )?;
    Ok((changed, at))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_probe_never_reuses_old_status_or_closes_changed_overlay() {
        let old = "› /status\nAccount: fixture\nWeekly limit: 77% left\n› \n";
        let no_read = "› /status\nAccount: fixture\nWeekly limit: 77% left\n› /status\nLoading...\n";
        let fresh = "› /status\nAccount: fixture\nWeekly limit: 77% left\n› /status\nAccount: fixture\nWeekly limit: 79% left\n› \n";
        assert!(new_usage_reading("codex", old, no_read, Utc::now()).is_none());
        assert!(new_usage_reading("codex", old, old, Utc::now()).is_none());
        assert!(new_usage_reading("codex", old, &format!("{old}unrelated log\n"), Utc::now()).is_none());
        assert_eq!(new_usage_reading("codex", old, fresh, Utc::now()).unwrap().weekly_remaining_pct, Some(79.0));
        let pane = "Settings  Status   Config   Usage   Stats\nCurrent week (all models)\n13% used\n";
        assert!(usage_overlay("claude", pane));
        assert_eq!(new_usage_reading("claude", "❯ \n", pane, Utc::now()).unwrap().weekly_remaining_pct, Some(87.0));
        for tail in ["❯ draft typed by human", "✶ Considering… (esc to interrupt)",
            "Quick safety check: Is this a project you created?\n❯ No, exit\nYes, I trust this folder"] {
            assert!(!usage_overlay("claude", &format!("{pane}{tail}\n")));
        }
        assert!(!tmux::screen_has_empty_prompt("codex", "› draft typed by a human\nContext 90% left\n"));
        assert!(tmux::screen_has_empty_prompt("claude", "❯ \n"));
    }

    /// A codex screen: the end of `transcript` in `rows` rows, then the prompt and codex's real idle footer.
    fn codex_screen(rows: usize, transcript: &str) -> String {
        const BOTTOM: &str = "\n› Ask Codex to do anything\n\n  GPT-6.2-Sol high · ~/example/project ·\n  Context 86% left · weekly 22% left · 1.23M used · 0.45M out · Main [default]\n  ← for agents · ? for shortcuts\n";
        let room = rows - BOTTOM.lines().count();
        let lines: Vec<&str> = transcript.lines().collect();
        let shown = &lines[lines.len().saturating_sub(room)..];
        format!("{}\n{}{BOTTOM}", shown.join("\n"), "\n".repeat(room - shown.len()))
    }

    /// The card from the source of codex 0.172.0, with made-up values. `limits` are its (label, value) rows.
    fn codex_card(limits: &[(&str, &str)]) -> String {
        let row = |(label, value): &(&str, &str)| format!("  {:<17}{value}\n", format!("{label}:"));
        let details = [("Model", "GPT-6.2-Sol (reasoning high, summaries auto)"), ("Model provider", "openai"), ("Directory", "~/example/project"),
            ("Permissions", "Full Access"), ("Agents.md", "AGENTS.md"), ("Account", "person@example.com (Example)"), ("Thread name", "example"),
            ("Session", "00000000-0000-0000-0000-000000000000"), ("Forked from", "00000000-0000-0000-0000-000000000001")].iter().map(row).collect::<String>();
        format!("/status\n\n  >_ OpenAI Codex (v0.172.0)\n\n  Visit https://chatgpt.com/settings/usage for up-to-date\n  information on rate limits and credits\n\n{details}\n{}{}",
            row(&("Context window", "86% left (38K used / 272K)")), limits.iter().map(row).collect::<String>())
    }

    const CODEX_WEEKLY: (&str, &str) = ("Weekly limit", "[████░░░░░░░░░░░░░░░░] 22% left (resets 3:41 AM on 2 Dec)");
    const CODEX_CREDITS: (&str, &str) = ("Credits", "56777 credits");

    /// #141: on 24 rows the card's command line is off the screen, so it is read by its layout.
    #[test]
    fn codex_card_is_read_by_its_layout_at_24_rows() {
        let before = codex_screen(24, &"• Done.\n".repeat(30));
        let read = |limits: &[(&str, &str)], more: &str| {
            let current = codex_screen(24, &format!("• Done.\n\n{}{more}", codex_card(limits)));
            assert_eq!(current.lines().count(), 24);
            assert!(limits.is_empty() || !current.lines().any(|l| l == "/status"), "{current}");
            new_usage_reading("codex", &before, &current, Utc::now())
        };
        let full = read(&[CODEX_WEEKLY, CODEX_CREDITS], "").unwrap();
        assert_eq!((full.weekly_remaining_pct, full.credits_balance, full.five_hour_remaining_pct), (Some(22.0), Some(56777.0), None));
        assert_eq!((full.source.as_str(), full.account_label.as_deref()), ("usage_cmd", Some("person@example.com (Example)")));
        assert!(full.weekly_resets_at.is_some());
        assert_eq!(read(&[CODEX_WEEKLY], "").unwrap().credits_balance, None);
        let five = ("5h limit", "[███████████░░░░░░░░░] 55% left (resets 9:25 AM)");
        assert_eq!(read(&[five, CODEX_WEEKLY, CODEX_CREDITS], "").unwrap().five_hour_remaining_pct, Some(55.0));
        // A wrapped reset time is joined to its row. "Thread usage" can follow the limits.
        let wrapped = [("Weekly limit", "[████░░░░░░░░░░░░░░░░] 22% left\n                   (resets 3:41 AM on\n                   2 Dec)"), CODEX_CREDITS];
        assert_eq!(read(&wrapped, "").unwrap().weekly_resets_at, full.weekly_resets_at);
        assert_eq!(read(&[CODEX_WEEKLY, CODEX_CREDITS], "\n  Thread usage:    50 credits\n    Models:        Example 100%\n"), Some(full));
        // Another model's limits are never taken as codex's own.
        assert_eq!(read(&[CODEX_WEEKLY, ("Example limit", ""), five], "").unwrap().five_hour_remaining_pct, None);
        // Not complete, out of date, or cut off: no reading.
        for limits in [&[][..], &[("Weekly limit", "[████░░░░")], &[("Weekly limit", "[████░░░░░░░░░░░░░░░░] 22%")], &[CODEX_WEEKLY, ("Credits", "567")],
            &[("Limits", "refresh requested; run /status again shortly.")],
            &[CODEX_WEEKLY, ("Warning", "limits may be stale - run /status again shortly.")]] {
            assert!(read(limits, "").is_none(), "{limits:?}");
            assert!(settled_codex_reading(&before, &codex_screen(24, &codex_card(limits)), Utc::now()).is_none(), "settled: {limits:?}");
        }
        // The old rule, with the "/status" line visible, refuses the warning too, even when it is wrapped.
        let visible = |warning: &str| new_usage_reading("codex", &before, &codex_screen(40, &codex_card(&[CODEX_WEEKLY, ("Warning", warning)])), Utc::now());
        assert!(visible("example").is_some());
        assert!(visible("limits may be\n                   stale - run /status again shortly.").is_none());
        let tall: Vec<(&str, &str)> = std::iter::once(CODEX_WEEKLY).chain((0..16).map(|_| ("Example limit", "more"))).collect();
        assert!(read(&tall, "").is_none(), "a limit may be off the top of the screen");
    }

    /// #141: before the 3 seconds are up, only a card's position proves that it is new. Its numbers never do.
    #[test]
    fn codex_card_is_new_only_when_its_position_proves_it() {
        let card = codex_card(&[CODEX_WEEKLY, CODEX_CREDITS]);
        let changed = card.replace("22% left", "21% left");
        let read = |rows: usize, before: &str, after: &str| new_usage_reading("codex", &codex_screen(rows, before), &codex_screen(rows, after), Utc::now())
            .map(|p| p.weekly_remaining_pct.unwrap());
        let chat = "• One\n\n• Two\n\n";
        for rows in [30, 40, 60] { // the old card stays visible, or all but its end scrolls off; same numbers or not
            assert_eq!(read(rows, &format!("{chat}{card}"), &format!("{chat}{card}\n{card}")), Some(22.0), "{rows}");
            assert_eq!(read(rows, &format!("{chat}{card}"), &format!("{chat}{card}\n{changed}")), Some(21.0), "{rows}");
        }
        // An old card with a message after it is not the last thing, so a card that now fills the screen is new.
        let old_then_message = format!("{chat}{card}\n• Three\n");
        assert_eq!(read(24, &old_then_message, &format!("{old_then_message}\n{card}")), Some(22.0));
        for (why, rows, before, after) in [
            ("nothing new", 24, card.clone(), card.clone()),
            ("24 rows: the new card looks the same as the old one", 24, card.clone(), format!("{card}\n{card}")),
            ("24 rows: the old card may only have changed", 24, card.clone(), changed.clone()),
            ("the old card only changed", 40, format!("{chat}{card}"), format!("{chat}{changed}")),
            ("a repeated screen: the last old card only grew", 40, format!("{card}\n{card}\n{card}"), format!("{card}\n{card}\n{card}\n  Thread usage:    50 credits\n")),
            ("an old card came back after a message went away", 40, format!("{chat}{card}\n• Three\n"), format!("{chat}{card}")),
            ("nothing is known about what was there", 24, String::new(), format!("{chat}{card}")),
        ] {
            assert_eq!(read(rows, &before, &after), None, "{why}");
        }
    }

    /// #141: text that only looks like part of a card never counts, and neither does a card on an unsafe screen.
    #[test]
    fn codex_card_never_comes_from_chat_text_or_an_unsafe_screen() {
        let before = "• One\n\n• Two\n";
        let card = codex_card(&[CODEX_WEEKLY, CODEX_CREDITS]);
        let no_command = card.trim_start_matches("/status\n\n");
        let read = |screen: &str| new_usage_reading("codex", &codex_screen(40, before), screen, Utc::now());
        let good = codex_screen(40, &format!("{before}\n{no_command}"));
        assert!(read(&good).is_some(), "{good}");
        let indented = no_command.lines().map(|l| format!("  {l}\n")).collect::<String>();
        for (why, transcript) in [
            ("a quoted card in a new message", format!("{before}\n• Here it is:\n\n{no_command}")),
            ("a quoted card, indented like a message", format!("{before}\n• Here it is:\n\n{indented}")),
            ("tool output", format!("{before}\n• Ran cat example.txt\n  └ Context window:  86% left\n    Weekly limit:    [████░░░░░░░░░░░░░░░░] 22% left\n")),
            ("only limit lines", format!("{before}\n  Context window:  86% left\n  Weekly limit:    {}\n", CODEX_WEEKLY.1)),
            ("text after the card", format!("{before}\n{no_command}\n• Three\n")),
            ("text inside the card", format!("{before}\n{}", no_command.replace("  Agents.md:", "• Three\n  Agents.md:"))),
            ("a value too far left", format!("{before}\n{}", no_command.replace("Account:         ", "Account:  "))),
            ("a value too far right", format!("{before}\n{}", no_command.replace("Account:         ", "Account:          "))),
            ("a row without its indent", format!("{before}\n{}", no_command.replace("  Account:         ", "Account:           "))),
            ("a wrapped value without its first line", format!("{before}\n{}", no_command.replace("  Model:           ", "                   "))),
            ("no heading", format!("{before}\n{}", no_command.replace("  Visit https://chatgpt.com/settings/usage for up-to-date\n  information on rate limits and credits\n\n", ""))),
            ("two blank lines", format!("{before}\n{}", no_command.replace("\n\n  Context", "\n\n\n  Context"))),
            ("another part after the card", format!("{before}\n{no_command}\n  Example:         text\n")),
        ] {
            assert_ne!(codex_screen(40, &transcript), good, "{why}");
            assert!(read(&codex_screen(40, &transcript)).is_none(), "{why}");
        }
        // A quoted card that fills a 24-row screen, with the card's text indented as in a message.
        assert!(new_usage_reading("codex", &codex_screen(24, before), &codex_screen(24, &format!("• Here it is:\n\n{indented}")), Utc::now()).is_none());
        let prompt = "› Ask Codex to do anything";
        for (why, with) in [
            ("working", format!("• Working (3s • esc to interrupt)\n\n{prompt}")),
            ("scrolled up", format!("                             ↓ Back to bottom · esc\n{prompt}")),
            ("approval", format!("Permission required: press enter to confirm\n{prompt}")),
            ("draft", "› half a message".to_string()),
        ] {
            assert!(read(&good.replace(prompt, &with)).is_none(), "{why}");
        }
    }

    /// #131: the two checks must stay different. Reading usage may go ahead with the listed background work; switching
    /// and relaunch never may. Anything not listed refuses in both.
    #[test]
    fn usage_read_allows_listed_background_work_and_relaunch_never_does() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let claude = |footer: &str| format!("  Done.\n────────\n❯\u{a0}\n────────\n  {footer}\n"); // the real prompt: e2 9d af c2 a0
        assert!(claude("").as_bytes().windows(5).any(|w| w == [0xe2, 0x9d, 0xaf, 0xc2, 0xa0]));
        let strict = |cli: &str, screen: &str| tmux::no_work_to_interrupt_proven(&conn, cli, cli, screen).unwrap();
        for footer in ["⏵⏵ bypass permissions on · 1 shell", "⏵⏵ bypass permissions on (shift+tab to cycle) · 3 shells",
            "⏵⏵ bypass permissions on · 1 local agent · 2 shells", "2 local agents · ⏵⏵ bypass permissions on"] {
            assert!(tmux::usage_read_screen("claude", &claude(footer)).is_some(), "usage should read: {footer}");
            assert!(!strict("claude", &claude(footer)), "relaunch must refuse: {footer}");
        }
        // Only the listed text may change between two looks at the screen.
        let one = tmux::usage_read_screen("claude", &claude("⏵⏵ bypass permissions on · 1 shell"));
        assert_eq!(one, tmux::usage_read_screen("claude", &claude("⏵⏵ bypass permissions on · 2 shells")));
        assert_ne!(one, tmux::usage_read_screen("claude", &claude("⏵⏵ accept edits on")));
        // No real sample yet, so these keep refusing.
        for footer in ["⏵⏵ bypass permissions on · 1 monitor", "⏵⏵ bypass permissions on · 1 shell · ↓ to manage",
            "⏵⏵ bypass permissions on · 2 background tasks", "⏵⏵ bypass permissions on · 1 unknown worker",
            "⏵⏵ bypass permissions on · 1 shell · esc to interrupt", "⏵⏵ bypass permissions on · 1 shell · …",
            "⏵⏵ bypass permissions on · 0 shells", "⏵⏵ accept edits on · 1 shell", "1 shell"] {
            assert!(tmux::usage_read_screen("claude", &claude(footer)).is_none(), "usage must refuse: {footer}");
            assert!(!strict("claude", &claude(footer)), "relaunch must refuse: {footer}");
        }
        let ok = claude("⏵⏵ bypass permissions on · 1 shell");
        for (why, screen) in [
            ("working: spinner line", ok.replace("  Done.", "✻ Churning… (12s · ↓ 3.1k tokens)")),
            ("draft", ok.replace("❯\u{a0}", "❯\u{a0}half a message")),
            ("draft that quotes a footer", ok.replace("❯\u{a0}", "❯\u{a0}x\n  ⏵⏵ bypass permissions on · 1 shell")),
            ("approval", ok.replace("  Done.", "Do you want to proceed?\n❯ 1. Yes\n  2. No\nEsc to cancel · Tab to amend")),
            ("second empty prompt", ok.replace("  Done.", "❯\n  Done.")),
            ("second empty prompt, exact bytes", ok.replace("  Done.", "❯\u{a0}\n  Done.")),
            ("helper row with no real idle sample", format!("{ok}  ◯ general-purpose  Example task  4m 12s\n")),
            ("feedback question", ok.replace("  Done.", " How's the CLI experience so far? Help us improve:\n [1] Good  [2] Fine  [3] Bad  [0] Skip")),
        ] {
            assert!(tmux::usage_read_screen("claude", &screen).is_none(), "usage must refuse: {why}\n{screen}");
        }
        // A real Claude screen at work (made-up text): an empty prompt, a line above the footer, a cut-off footer and helper rows.
        let working = "❯\u{a0}\n────────\n  person@host:~/example\n  ⏵⏵ bypass permissions on · 10 background tasks · ⧉ 13 · esc to interrupt · …\n  ● main\n  ◯ general-purpose  Example helper one fi… 4h 36m 16s · ↓ 371.9k tokens\n  ◯ general-purpose  waiting on 3 shells, 1 subagent · Example two …\n  ◯ general-purpose  Running an example ch…    30m 16s · ↓ 762.0k tokens\n";
        // Without "esc to interrupt" the "…" may still hide it, so these refuse.
        for screen in [working.to_string(), working.replace(" · esc to interrupt", ""), working.replace(" · esc to interrupt · …", ""),
            ok.replace("1 shell", "1 shell · …"), ok.replace("1 shell", "1 sh…")] {
            assert!(tmux::usage_read_screen("claude", &screen).is_none(), "usage must refuse:\n{screen}");
            assert!(!strict("claude", &screen), "relaunch must refuse:\n{screen}");
        }
        assert!(tmux::usage_read_screen("claude", &ok.replace("  Done.", "✻ Cooked for 1m 6s")).is_some(), "a finished turn is idle");
        // codex: the layout of a real idle screen (made-up path and numbers), where a helper is only in the records.
        let codex = "› Ask Codex to do anything\n  GPT-6.2-Sol high · ~/example/project/main ·\n  Context 31% left · weekly 44% left · 1.23M used · 0.45M out · Main [default]\n  ← for agents · ? for shortcuts                       ⚠ 1 warning · f2 to view\n";
        assert!(strict("codex", codex));
        conn.execute("INSERT INTO peers(id,vendor,role) VALUES('codex','openai','peer')", []).unwrap();
        conn.execute("INSERT INTO subagents(id,peer_id,status,started_at,last_seen_at) VALUES('h','codex','running','t','t')", []).unwrap();
        assert!(!strict("codex", codex), "relaunch must refuse with a recorded helper");
        assert!(tmux::usage_read_screen("codex", codex).is_some());
        for (why, screen) in [("working", format!("• Working (12s • esc to interrupt)\n{codex}")),
            ("subagent view", format!("{codex}This sub-agent is controlled by its parent. Direct input is disabled.\n")),
            ("draft", codex.replace("Ask Codex to do anything", "half a message")),
            ("cut-off footer", codex.replace("f2 to view", "f2 to v…")), ("unknown text", codex.replace("f2 to view", "2 new things"))] {
            assert!(tmux::usage_read_screen("codex", &screen).is_none(), "usage must refuse: {why}");
        }
    }

    /// #131: Claude's spinner refuses wherever it is above the prompt, even in a screen that never changes. Each screen
    /// hides "esc to interrupt". Made-up text, with the layout of a real working screen.
    #[test]
    fn usage_read_refuses_claudes_spinner_anywhere_above_the_prompt() {
        let rule = "─────────────────────────────── example-session ─";
        let screen = |above: &str, rule: &str| format!("{above}\n{rule}\n❯\u{a0}\n────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n");
        let read = |above: &str| tmux::usage_read_screen("claude", &screen(above, rule)).is_some();
        let notice = "                         Example notice       ✔ Update installed · restart to apply";
        let many = (0..25).map(|i| format!("  notice {i}\n")).collect::<String>();
        for (why, above) in [
            ("real layout, notice below it", format!("  some output\n✻ Newspapering… (8s · ↓ 592 tokens)\n{notice}")),
            ("another word and symbol", format!("  some output\n✢ Example working… (1m 2s · ↑ 1.2k tokens)\n{notice}")),
            ("a symbol not seen before", "  some output\n◐ Pondering… (3s)".to_string()),
            ("no timer", format!("  some output\n✻ Newspapering…\n{notice}")),
            ("no …, but a timer and tokens", "  some output\n✻ Newspapering (8s · ↓ 592 tokens)".to_string()),
            ("wrapped before its …", "  some output\n✻ Newspa\npering… (8s · ↓ 592 tokens)".to_string()),
            ("far above the prompt", format!("✻ Newspapering… (8s · ↓ 592 tokens)\n{many}")),
            ("a tool that is still running", "● Example tool\n  ⎿  Running…".to_string()),
            // Near the two lines shown after a turn. Only their exact forms are accepted.
            ("waiting, with …", format!("  some output\n✻ Waiting for 3 background agents to finish…\n{notice}")),
            ("waiting, with a timer", format!("  some output\n✻ Waiting for 3 background agents to finish (8s)\n{notice}")),
            ("waiting, with … and a timer", format!("  some output\n✻ Waiting for 3 background agents to finish… (8s · ↓ 592 tokens)\n{notice}")),
            ("waiting, extra words after", format!("  some output\n✻ Waiting for 3 background agents to finish now\n{notice}")),
            ("waiting, extra words before", format!("  some output\n✻ Still waiting for 3 background agents to finish\n{notice}")),
            ("another verb", format!("  some output\n✻ Asking 3 background agents to finish\n{notice}")),
            ("a count of 0", format!("  some output\n✻ Waiting for 0 background agents to finish\n{notice}")),
            ("not a number", format!("  some output\n✻ Waiting for some background agents to finish\n{notice}")),
            ("not a whole number", format!("  some output\n✻ Waiting for 3.5 background agents to finish\n{notice}")),
            ("a number written 03", format!("  some output\n✻ Waiting for 03 background agents to finish\n{notice}")),
            ("a count that is too large", format!("  some output\n✻ Waiting for 1000 background agents to finish\n{notice}")),
            ("a count and word that do not agree", format!("  some output\n✻ Waiting for 1 background agents to finish\n{notice}")),
            ("workflows: documented, but no real screen", format!("  some output\n✻ Waiting for 2 workflows to finish\n{notice}")),
            ("a spinner above the waiting line", format!("  some output\n✻ Newspapering… (8s · ↓ 592 tokens)\n✻ Waiting for 3 background agents to finish\n{notice}")),
            ("a spinner below the waiting line", format!("  some output\n✻ Waiting for 3 background agents to finish\n✻ Newspapering… (8s · ↓ 592 tokens)\n{notice}")),
            ("another line with the symbol", format!("  some output\n✻ Example text\n{notice}")),
            ("a duration with extra words", format!("  some output\n✻ Cooked for 1m 6s so far\n{notice}")),
            ("a duration of 0", "  some output\n✻ Cooked for 0s".to_string()),
            ("no duration", "  some output\n✻ Cooked for".to_string()),
            ("seconds above 59", "  some output\n✻ Cooked for 60s".to_string()),
            ("minutes above 59", "  some output\n✻ Cooked for 60m 1s".to_string()),
            ("0 minutes", "  some output\n✻ Cooked for 0m 5s".to_string()),
            ("hours: not documented", "  some output\n✻ Cooked for 1h 2m 3s".to_string()),
            ("an unknown unit", "  some output\n✻ Cooked for 3w".to_string()),
            ("two words: not documented", "  some output\n✻ Example cooked for 23s".to_string()),
            ("a duration with …", "  some output\n✻ Cooked for 23s…".to_string()),
            ("a duration with … before for", "  some output\n✻ Cooking… for 23s".to_string()),
            ("a duration with brackets", "  some output\n✻ Cooked for 23s (example)".to_string()),
            ("a duration with a token count", "  some output\n✻ Cooked for 23s · ↓ 592 tokens".to_string()),
            ("a second separator", "  some output\n✻ Cooked for 23s · done 6:05 PM · example".to_string()),
            ("an empty separator", "  some output\n✻ Cooked for 23s ·".to_string()),
            ("text after the time", "  some output\n✻ Cooked for 23s · done 6:05 PM now".to_string()),
            ("not a time", "  some output\n✻ Cooked for 23s · done 25:99 PM".to_string()),
            ("a spinner above an end-of-turn line", format!("✻ Newspapering… (8s · ↓ 592 tokens)\n✻ Sautéed for 23s · done 6:05 PM\n{notice}")),
            ("a spinner below an end-of-turn line", format!("✻ Sautéed for 23s · done 6:05 PM\n✻ Newspapering… (8s · ↓ 592 tokens)\n{notice}")),
            ("a duration with no seconds", format!("  some output\n✻ Cooked for 23\n{notice}")),
        ] {
            assert!(!read(&above), "usage must refuse: {why}\n{above}");
        }
        // Forms with a real screen or a documented example. They let the check go on. They are not a sign of idle.
        for above in ["  some output", "● Bash(cd example && git status…)\n  ⎿  … +12 lines (ctrl+o to expand)\n✻ Cooked for 1m 6s",
            "✻ Sautéed for 23s · done 6:05 PM", "✻ Worked for 5s", "✻ Exampled for 10m 0s · done 12:00 AM", "✻ Waiting for 1 background agent to finish",
            &format!("  some output\n✻ Waiting for 3 background agents to finish\n{notice}"), &format!("  some output\n{notice}")] {
            assert!(read(above), "no sign of work:\n{above}");
        }
        for (why, s) in [("no rule above the prompt", screen("  some output", "  plain text")), ("a different rule", screen("  some output", "════════════")),
            ("nothing visible above the rule", screen("", rule))] {
            assert!(tmux::usage_read_screen("claude", &s).is_none(), "usage must refuse: {why}\n{s}");
        }
        // Whatever changes above the prompt, two looks differ. This is also so for a notice just above it.
        let look = |above: &str| tmux::usage_read_screen("claude", &screen(above, rule)).unwrap();
        assert_ne!(look("  output 1"), look("  output 2"));
        assert_ne!(look(&format!("  output\n{notice}")), look("  output"));
    }

    #[test]
    fn undoing_an_attempt_time_never_touches_a_newer_one() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let time = || get_meta(&conn, "k");
        let first = save_attempt_time(&conn, "k".into()).unwrap();
        undo_attempt_time(&conn, &first).unwrap();
        assert_eq!(time(), None);
        set_meta(&conn, "k", "earlier").unwrap();
        let second = save_attempt_time(&conn, "k".into()).unwrap();
        assert_eq!(time(), Some(second.1.clone()));
        undo_attempt_time(&conn, &second).unwrap();
        assert_eq!(time().as_deref(), Some("earlier"), "the earlier time is back");
        let older = save_attempt_time(&conn, "k".into()).unwrap();
        let newer = save_attempt_time(&conn, "k".into()).unwrap();
        undo_attempt_time(&conn, &older).unwrap();
        assert_eq!(time(), Some(newer.1), "the newer attempt's time stays");
    }

    /// #131: Claude's real idle and working screens (made-up text, real layout and bytes). Only the exact idle form reads.
    #[test]
    fn usage_read_accepts_only_claudes_exact_idle_footer_with_helper_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let screen = |above: &str, prompt: &str, footer: &str, rows: &str| format!("{above}\n────────\n{prompt}\n────────\n  person@host:/example/project\n  {footer}\n{rows}");
        let rows = "  ● main\n  ◯ general-purpose  Example helper one …  4h 38m 4s · ↓ 396.0k tokens\n  ◯ general-purpose  Example two… 2h 41m 56s · ↓ 668.6k tokens\n  ◯ general-purpose  waiting on 1 shell · Example three (…\n";
        let footer = "⏵⏵ bypass permissions on · 14 background tasks · ⧉ 13 · ← 1 agent · ↓ to ma…";
        // The area above the prompt of a real screen that was very likely idle.
        let done = "  Example output\n✻ Waiting for 3 background agents to finish\n                      Example notice    ✔ Update installed · restart to apply";
        let empty = "❯\u{a0}";
        let read = |s: &str| tmux::usage_read_screen("claude", s);
        let idle = screen(done, empty, footer, rows);
        assert!(read(&idle).is_some(), "the real idle layout");
        for cut in ["↓ to manage", "↓ to manag…", "↓ to mana…", "↓ to man…", "↓ to m…"] { // other widths
            assert!(read(&idle.replace("↓ to ma…", cut)).is_some(), "{cut}");
        }
        // Timers, token counts and the number of tasks may change between two looks; the rest may not.
        let later = idle.replace("4h 38m 4s", "4h 38m 7s").replace("396.0k", "397.2k").replace("14 background", "15 background");
        assert_eq!(read(&idle), read(&later));
        assert_ne!(read(&idle), read(&idle.replace("  Example output", "  New text")));
        // #141: a last row that counts the helpers that are not shown. The count may change too.
        let more = format!("{idle}  ↓ 9 more\n");
        assert_eq!(read(&more), read(&idle));
        assert_eq!(read(&more), read(&more.replace("↓ 9 more", "↓ 12 more")));
        // Switching and relaunch never accept these screens.
        for screen in [&idle, &more] {
            assert!(!tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", screen).unwrap());
        }
        for (why, refused) in [
            ("working, real layout", idle.replace("← 1 agent · ↓ to ma…", "esc to interrupt · …")),
            ("working, wide enough to show every hint", idle.replace("← 1 agent", "esc to interrupt")),
            ("working: spinner above the waiting line and the notice", screen(&format!("✻ Newspapering… (8s · ↓ 592 tokens)\n{done}"), empty, footer, rows)),
            ("working: waiting line with …", idle.replace("agents to finish", "agents to finish…")),
            ("working: spinner line, but no interrupt hint", screen("✻ Churning… (12s · ↓ 3.1k tokens)", empty, footer, rows)),
            ("parts in a different order", idle.replace("14 background tasks · ⧉ 13 · ← 1 agent", "← 1 agent · 14 background tasks · ⧉ 13")),
            ("plain cut-off", idle.replace("↓ to ma…", "…")),
            ("cut off before a known hint", idle.replace("← 1 agent · ↓ to ma…", "← 1 ag…")),
            ("cut off too early to tell", idle.replace("↓ to ma…", "↓ to …")),
            ("a different hint", idle.replace("↓ to ma…", "↓ to resume subagent")),
            ("an unknown part", idle.replace("← 1 agent", "← 1 agent · 2 new")),
            ("a missing part", idle.replace(" · ← 1 agent", "")),
            ("a plural with no sample", idle.replace("← 1 agent", "← 2 agents")),
            ("another view is open", idle.replace("● main", "◯ main")),
            ("no helper rows", screen(done, empty, footer, "  ● main\n")),
            ("no rows at all", screen(done, empty, footer, "")),
            ("an unknown row", format!("{idle}  ◆ something else\n")),
            ("a helper asks for permission", idle.replace("waiting on 1 shell", "needs permission")),
            ("draft", screen(done, "❯\u{a0}half a message", footer, rows)),
            ("approval", screen("Do you want to proceed?\n❯ 1. Yes\n  2. No\nEsc to cancel · Tab to amend", empty, footer, rows)),
        ] {
            assert!(read(&refused).is_none(), "usage must refuse: {why}\n{refused}");
        }
        // KNOWN LIMIT, not a safe case: the main task is working, but nothing visible shows it ("esc to interrupt" is
        // cut off and there is no spinner line). Its screen can be the same as an idle one, so this is accepted. Only
        // the look 3 seconds later can still refuse it, and only if something above the prompt changes in that time.
        assert!(read(&screen("  Output of a frozen tool", empty, footer, rows)).is_some());
    }

    /// #131: agy's rows are read only where real ones appear, and only while its footer says it is idle.
    #[test]
    fn usage_read_accepts_agys_exact_helper_rows_only_when_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let footer = "? for shortcuts                             Gemini 4 Neon · high · 1 subagent(s)";
        let screen = |above: &str, prompt: &str, rows: &str, footer: &str| format!("{above}\n────────\n{prompt}\n────────\n{rows}\n────────\n{footer}\n");
        let item = "  ● Agent(self: Item #999 Example Helper)  Generating · 4h44m3s";
        let shot = "  ● Agent(self: Example Baseline Runner) · Gemini 4 Neon  Generating · 5h32m13s";
        let command = "● [09:32:53] sleep 30 running";
        let read = |s: &str| tmux::usage_read_screen("agy", s);
        for rows in [item, shot, command, &format!("{item}\n{shot}\n{command}")] {
            let idle = screen("  Done.", ">", rows, footer);
            assert!(read(&idle).is_some(), "{rows}");
            assert!(!tmux::no_work_to_interrupt_proven(&conn, "agy", "agy", &idle).unwrap(), "relaunch must refuse: {rows}");
        }
        assert_eq!(read(&screen("  Done.", ">", item, footer)), read(&screen("  Done.", ">", &item.replace("44m3s", "45m57s"), footer)));
        for (why, refused) in [
            ("working, real layout", screen("⣯  0/5 steps · Running command... 1s", ">", item, &footer.replace("? for shortcuts", "esc to cancel  "))),
            ("working, no spinner line", screen("  Done.", ">", item, &footer.replace("? for shortcuts", "esc to cancel  "))),
            ("draft", screen("  Done.", "> half a message", item, footer)),
            ("a row inside a draft", format!("  Done.\n────────\n>\n{item}\n────────\n{footer}\n")),
            ("a command row above the prompt", screen(command, ">", item, footer)),
            ("a state with no real sample", screen("  Done.", ">", &item.replace("Generating", "Waiting for approval"), footer)),
            ("an unknown row", screen("  Done.", ">", "  ◆ something else", footer)),
            ("an unknown footer part", screen("  Done.", ">", item, &format!("{footer} · 2 new"))),
            ("approval", screen("Permission required: press enter to confirm", ">", item, footer)),
            ("feedback question", format!("  Done.\n How's the CLI experience so far? Help us improve:\n [1] Good  [2] Fine  [3] Bad  [0] Skip\n{footer}\n")),
        ] {
            assert!(read(&refused).is_none(), "usage must refuse: {why}\n{refused}");
        }
        // Busy counts only if this screen is what makes agy busy. That never stands in for the screen check itself.
        let bg = screen("  Done.", ">", command, "? for shortcuts   Gemini 4 Neon · high");
        assert!(usage_read_status_ok("agy", "busy", &bg) && read(&bg).is_some());
        assert!(!usage_read_status_ok("agy", "busy", &screen("  Done.", ">", "", footer)));
        assert!(!usage_read_status_ok("claude", "busy", &bg));
        for status in ["asking", "rate_limited", "starting", "dead"] { assert!(!usage_read_status_ok("agy", status, &bg), "{status}"); }
    }

    /// #141: agy's real footer with a task count, "/tasks" and credits. Switching and relaunch still refuse each part.
    #[test]
    fn usage_read_accepts_agys_task_footer_only_when_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let model = "? for shortcuts    Gemini 4 Neon · high";
        let real = format!("{model} · 1 task(s) · /tasks · AI Credits: 17136");
        let timer = "● [10:48:40] 33m timer running\n────────\n";
        let screen = |prompt: &str, rows: &str, footer: &str| format!("  Done.\n────────\n{prompt}\n────────\n{rows}{footer}\n");
        let read = |s: &str| tmux::usage_read_screen("agy", s);
        for (rows, footer) in [(timer, real.clone()), ("", real.clone()), ("", format!("{model} · 12 task(s)")),
            ("", format!("{model} · AI Credits: 17136")), (timer, format!("{model} · 2 subagent(s) · 1 task(s) · /tasks"))] {
            let idle = screen(">", rows, &footer);
            assert!(read(&idle).is_some(), "{idle}");
            assert!(!tmux::no_work_to_interrupt_proven(&conn, "agy", "agy", &idle).unwrap(), "relaunch must refuse:\n{idle}");
            let status = tmux::classify_screen("agy", &idle).0;
            assert!(usage_read_status_ok("agy", status, &idle), "{status}:\n{idle}");
        }
        for refused in [
            screen(">", timer, &real.replace("? for shortcuts", "esc to cancel  ")),
            screen("> half a message", timer, &real),
            screen(">", timer, &real).replace("  Done.", "Permission required: press enter to confirm"),
            screen(">", "", &format!("{model} · /tasks")),
            screen(">", "", &format!("{model} · /tasks · 1 task(s)")),
            screen(">", "", &format!("{model} · 1 task(s) · AI Credits: 17136 · /tasks")),
            screen(">", "", &format!("{model} · 0 task(s)")),
            screen(">", "", &format!("{model} · 1 task(s) running")),
            screen(">", "", &format!("{model} · 1 task")),
            screen(">", "", &format!("{model} · AI Credits: low")),
            format!("  Done.\n>\n{real}\n"), // not below the prompt box
            format!("  Done.\n How's the CLI experience so far? Help us improve:\n [1] Good  [0] Skip\n{real}\n"),
        ] {
            assert!(read(&refused).is_none(), "usage must refuse:\n{refused}");
        }
    }

    #[test]
    fn agy_interruption_signs_are_reported_but_old_text_is_not() {
        let idle = |rows: &str, above: &str| format!("{above}\n────────\n>\n────────\n{rows}? for shortcuts   Gemini 4 Neon · high\n");
        let row = "  ● Agent(self: Example)  Generating · 3s\n";
        let never = || -> Option<String> { panic!("looked again without a reason") };
        assert!(agy_interruption_sign(&idle(row, "  Done."), &idle(row, "  Done."), never).is_none());
        assert!(agy_interruption_sign(&idle(row, "Interrupted"), &idle(row, "Interrupted"), never).is_none(), "old text");
        assert!(agy_interruption_sign(&idle(row, "  Done."), &idle(row, "  Done.\nInterrupted"), never).is_some());
        assert!(agy_interruption_sign(&idle(row, "  Done."), &idle("", "  Done."), || Some(idle("", "  Done."))).is_some(), "still idle");
        let working = idle("", "⣯  Running command... 1s").replace("? for shortcuts", "esc to cancel");
        assert!(agy_interruption_sign(&idle(row, "  Done."), &idle("", "  Done."), || Some(working)).is_none(), "its main task started");
    }

    /// #131: tmux checks the screen and sends the one Escape together. A usage screen that has closed by then gets none.
    #[test]
    fn escape_goes_only_to_an_open_usage_screen() {
        let mut scratch = tmux::ScopedTestTmuxSocket::new().unwrap();
        scratch.preflight_start_scratch_server("escape-sentinel").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let claude = "❯ /usage\n   Settings  Status   Config   Usage   Stats\n   38% used\n   Esc to cancel\n";
        let agy = "> /usage\n└ Models & Quota\n  Weekly Limit Remaining\n    61.50%\n";
        let cases = [
            ("agy open, below an old message", "agy", agy.to_string(), false, true),
            ("claude open, below an old message", "claude", claude.to_string(), false, true),
            ("agy closed: its empty prompt is back", "agy", format!("{agy}────\n>\n────\nesc to cancel   Gemini 4 Neon\n"), false, false),
            ("claude closed: its real empty prompt (e2 9d af c2 a0) is back", "claude", format!("{claude}❯\u{a0}\n"), false, false),
            ("claude closed: its empty prompt with a plain space", "claude", format!("{claude}❯ \n"), false, false),
            ("claude closed: a suggestion is in its prompt", "claude", format!("{claude}❯\u{a0}Try \"write a test\"\n"), false, false),
            ("agy, another screen", "agy", "└ Something else\n".to_string(), false, false),
            ("claude, another screen", "claude", "  Pick a theme\n".to_string(), false, false),
            ("claude open, in copy mode", "claude", claude.to_string(), true, false),
        ];
        for (i, (why, cli, screen, copy_mode, want)) in cases.into_iter().enumerate() {
            let (screen_file, keys) = (tmp.path().join(format!("screen{i}")), tmp.path().join(format!("keys{i}")));
            std::fs::write(&screen_file, screen).unwrap();
            std::fs::write(&keys, "").unwrap();
            let session = format!("escape-{i}");
            scratch.track_session(&session);
            let tmux_run = |args: &[&str]| assert!(Command::new("tmux").arg("-S").arg(scratch.socket_path()).args(args).status().unwrap().success(), "{args:?}");
            let script = format!("stty -icanon -echo; cat '{}'; exec dd of='{}' bs=1 2>/dev/null", screen_file.display(), keys.display());
            tmux_run(&["new-session", "-d", "-x", "100", "-y", "40", "-s", &session, "-n", "pane", &script]);
            thread::sleep(Duration::from_millis(500));
            let target = format!("{session}:pane");
            let pane = tmux::pane_ready_for_keys(&target).unwrap();
            if copy_mode { tmux_run(&["copy-mode", "-t", &session]); }
            assert_eq!(tmux::pane_ready_for_keys(&target).is_none(), copy_mode, "{why}");
            let other = PaneProcess { pid: pane.pid + 1, ..pane.clone() };
            assert!(!tmux::send_escape_to_usage_screen(cli, &other).unwrap(), "{why}: the pane's process changed");
            assert_eq!(tmux::send_escape_to_usage_screen(cli, &pane).unwrap(), want, "{why}");
            thread::sleep(Duration::from_millis(300));
            assert_eq!(std::fs::read(&keys).unwrap(), if want { vec![0x1b] } else { vec![] }, "{why}");
        }
        // A respawned pane keeps its ID, but not its process.
        let old = tmux::pane_ready_for_keys("escape-0:pane").unwrap();
        assert!(Command::new("tmux").arg("-S").arg(scratch.socket_path())
            .args(["respawn-pane", "-k", "-t", "escape-0:pane", &format!("cat '{}'; sleep 30", tmp.path().join("screen0").display())]).status().unwrap().success());
        thread::sleep(Duration::from_millis(500));
        let new = tmux::pane_ready_for_keys("escape-0:pane").unwrap();
        assert_eq!(old.id, new.id);
        assert_ne!(old.pid, new.pid);
        assert!(!tmux::send_escape_to_usage_screen("agy", &old).unwrap(), "respawned pane");
        // A pane that does not exist. tmux gives no error here, so the process ID check is what refuses.
        assert!(tmux::pane_ready_for_keys("no-such-session:pane").is_none());
        for pid in [1, new.pid] {
            let gone = tmux::send_escape_to_usage_screen("agy", &PaneProcess { id: "%999999".into(), pid });
            assert!(!matches!(gone, Ok(true)), "a pane that is gone, pid {pid}: {gone:?}");
        }
    }

    #[test]
    fn peer_idle_footer_requires_positive_work_free_evidence() {
        let claude = "❯ \n────────────────\ntj@raptor:/home/tj/Developer/cuteafd\n⏵⏵ bypass permissions on · ⧉ 8";
        assert!(tmux::idle_footer_proven("claude", claude));
        for suffix in [" · 1 shell", " · 2 local agents", " · 1 monitor", " · 2 background tasks · 1 shell",
            " · 1 unknown worker", " · …", " · esc to interrupt", " ·"] {
            assert!(!tmux::idle_footer_proven("claude", &format!("{claude}{suffix}")), "{suffix}");
        }
        assert!(!tmux::idle_footer_proven("claude", "❯ \n"));
        assert!(!tmux::idle_footer_proven("claude", ""));
        assert!(!tmux::idle_footer_proven("claude", "❯ \n⏵⏵ bypass permi…"));
        assert!(!tmux::idle_footer_proven("claude", &claude.replace("❯ ", "❯ unsent draft")));
        assert!(tmux::idle_footer_proven("claude", &claude.replace("❯ ", "❯ Try \"write a test\"")));
        assert!(!tmux::idle_footer_proven("claude", &claude.replace("❯ ", "> ")));
        assert!(tmux::idle_footer_proven("agy", ">\n? for shortcuts    Gemini 4 Neon · high"));
        assert!(!tmux::idle_footer_proven("agy", ">\n? for shortcuts    Gemini 4 Neon · high · 1 subagent(s)"));
        let codex = "› Ask Codex to do anything\nGPT-6.2-Sol high · ~/Developer/cuteafd ·\nContext 54% left · weekly 69% left · 6.31M used · 1.14M out · Main [default]\n← for agents · ? for shortcuts  ⚠ 1 warning · f2 to view";
        assert!(tmux::idle_footer_proven("codex", codex));
        assert!(!tmux::idle_footer_proven("codex", &format!("{codex} · 1 monitor")));
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let quota = "You have reached your weekly limit.";
        assert!(tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", &format!("{quota}\n{claude}")).unwrap());
        for activity in ["✶ Considering… (esc to interrupt)", "⠋ Thinking...", "Permission required: press enter to confirm", "↓ to manage"] {
            let screen = format!("{quota}\n{activity}\n{claude}");
            assert!(!tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", &screen).unwrap(), "{activity}");
        }
        assert!(!tmux::no_work_to_interrupt_proven(&conn,"codex","codex",&format!("{quota}\n• Working (esc to interrupt)\n{codex}")).unwrap());
        assert!(!tmux::no_work_to_interrupt_proven(&conn,"agy","agy",&format!("{quota}\n● [09:32:53] sleep 30 running\n>\n? for shortcuts Gemini 4 Neon · high")).unwrap());
    }

    #[test]
    fn test_estimate_tokens_per_pct_full_weekly_cycle_jitter_and_reset() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp = tmp_dir.path().to_path_buf();
        let conn = crate::db::open_db(&tmp.join("test.db")).unwrap();

        let now = Utc::now();
        let ts = |mins_ago: i64| -> String {
            (now - ChronoDuration::minutes(mins_ago))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };

        // Prior week cycle (before weekly reset jump): 12% -> 10%
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, source, created_at)
             VALUES ('codex', 'default', 12.0, 'jsonl', ?1),
                    ('codex', 'default', 10.0, 'jsonl', ?2)",
            params![ts(4000), ts(3900)],
        )
        .unwrap();

        // Weekly reset jump to 80.0%, then 50 snapshots (> LIMIT 40!) with ±1% jitter down to 77.0%
        // Net drop MUST be exactly 80.0 - 77.0 = 3.0% (NOT inflated by jitter and NOT cut off at 40!)
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, source, created_at)
             VALUES ('codex', 'default', 80.0, 'jsonl', ?1)",
            params![ts(3000)],
        )
        .unwrap();
        for i in 1..=50 {
            let pct = if i < 20 {
                if i % 2 == 0 { 79.0 } else { 80.0 } // ±1% jitter around 79/80
            } else if i < 40 {
                if i % 2 == 0 { 78.0 } else { 79.0 } // ±1% jitter around 78/79
            } else {
                if i % 2 == 0 { 77.0 } else { 78.0 } // ends at 77.0 on i=50
            };
            conn.execute(
                "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, source, created_at)
                 VALUES ('codex', 'default', ?1, 'status_bar', ?2)",
                params![pct, ts(3000 - i * 20)],
            )
            .unwrap();
        }

        // Insert 300M tokens during the current cycle (and 999M before the reset, which MUST be excluded!)
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, created_at)
             VALUES ('codex', 'default', 999000000, 0, 0, 0, ?1),
                    ('codex', 'default', 300000000, 0, 0, 0, ?2)",
            params![ts(3950), ts(2500)],
        )
        .unwrap();

        let tpp = estimate_tokens_per_pct(&conn, "codex", "default").unwrap();
        assert_eq!(
            tpp,
            Some(100_000_000.0),
            "300M tokens / (80.0 - 77.0 = 3.0%) must equal 100M tokens/1%"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_discover_claude_coordinator_jsonl_excludes_repo_root() {
        let tmp = std::env::temp_dir().join(format!(
            "peerswarm-usage-i4-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        let repo_root = tmp.join("cuteafd");
        let state_dir = repo_root.join("peerswarm.state");
        let peers_dir = state_dir.join("peers");
        let fake_home = tmp.join("home");
        let projects = fake_home.join(".claude").join("projects");
        std::fs::create_dir_all(&projects).unwrap();

        let ws = Workspace {
            repo_root: repo_root.clone(),
            config_path: repo_root.join("peerswarm.toml"),
            config: toml::from_str("[project]\nname = \"test\"\nmaster = \"agy\"\n").unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: state_dir.clone(),
            work_dir: state_dir.join("work"),
            db_path: state_dir.join("work").join("peerswarm.db"),
            caches_dir: state_dir.join("caches"),
            data_dir: state_dir.join("work").join("data"),
            peers_dir: peers_dir.clone(),
            sessions_path: state_dir.join("work").join("sessions.json"),
            swarm_log_path: state_dir.join("work").join("swarm.log"),
        };

        // 1. Personal interactive session at repo root (MUST be excluded)
        let repo_enc = encode_claude_project_dir(&repo_root);
        let repo_proj = projects.join(&repo_enc);
        std::fs::create_dir_all(&repo_proj).unwrap();
        let personal_file = repo_proj.join("personal-interactive.jsonl");
        std::fs::write(&personal_file, "{}\n").unwrap();

        // 2. Sibling peer claude2 (MUST be excluded)
        let sib_enc = encode_claude_project_dir(&peers_dir.join("claude2").join("main"));
        let sib_proj = projects.join(&sib_enc);
        std::fs::create_dir_all(&sib_proj).unwrap();
        std::fs::write(sib_proj.join("sibling.jsonl"), "{}\n").unwrap();

        // 3. Coordinator claude/main + subagent (MUST be included)
        let coord_enc = encode_claude_project_dir(&peers_dir.join("claude").join("main"));
        let coord_proj = projects.join(&coord_enc);
        let sub_dir = coord_proj.join("sess-1").join("subagents");
        std::fs::create_dir_all(&sub_dir).unwrap();
        let coord_file = coord_proj.join("sess-1.jsonl");
        let sub_file = sub_dir.join("agent-a.jsonl");
        std::fs::write(&coord_file, "{}\n").unwrap();
        std::fs::write(&sub_file, "{}\n").unwrap();

        let found = discover_claude_coordinator_jsonl_files(&fake_home, &ws, "claude", None);
        let paths: Vec<PathBuf> = found.iter().map(|(p, _)| p.clone()).collect();
        assert!(paths.contains(&coord_file), "coordinator jsonl must be included");
        assert!(paths.contains(&sub_file), "coordinator subagent jsonl must be included");
        assert!(
            !paths.contains(&personal_file),
            "repo-root personal session must be excluded (I4)"
        );
        assert!(
            !paths.iter().any(|p| p.ends_with("sibling.jsonl")),
            "sibling peer session must be excluded"
        );

        // 4. Explicitly pinned session_id is included even outside peer dir
        let found_pinned = discover_claude_coordinator_jsonl_files(
            &fake_home,
            &ws,
            "claude",
            Some("personal-interactive"),
        );
        assert!(
            found_pinned.iter().any(|(p, _)| p == &personal_file),
            "explicitly pinned session_id should be included"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_primary_disk_paths_and_largest_total_sorting() {
        // 1. Configured primary path wins even if another mount has larger total_gib
        let mut raptor_disks = vec![
            ExternalHostDisk {
                path: "/".into(),
                available_gib: 500.0,
                total_gib: 1000.0,
            },
            ExternalHostDisk {
                path: "/mnt/fast8t".into(),
                available_gib: 3200.0,
                total_gib: 7400.0,
            },
            ExternalHostDisk {
                path: "/mnt/huge".into(),
                available_gib: 9000.0,
                total_gib: 16000.0,
            },
        ];
        sort_host_disks(&mut raptor_disks, Some("/mnt/fast8t"));
        assert_eq!(raptor_disks[0].path, "/mnt/fast8t");
        assert_eq!(raptor_disks[1].path, "/mnt/huge");
        assert_eq!(raptor_disks[2].path, "/");

        // 2. Configured maxq -> /data wins over WSL stub /
        let mut maxq_disks = vec![
            ExternalHostDisk {
                path: "/".into(),
                available_gib: 30.0,
                total_gib: 62.0,
            },
            ExternalHostDisk {
                path: "/data".into(),
                available_gib: 1800.0,
                total_gib: 3800.0,
            },
        ];
        sort_host_disks(&mut maxq_disks, Some("/data"));
        assert_eq!(maxq_disks[0].path, "/data");

        // 3. Unconfigured fallback: largest total_gib beats smaller root stub; ties break by path asc
        let mut fallback_disks = vec![
            ExternalHostDisk {
                path: "/".into(),
                available_gib: 30.0,
                total_gib: 62.0,
            },
            ExternalHostDisk {
                path: "/zdata".into(),
                available_gib: 1000.0,
                total_gib: 3800.0,
            },
            ExternalHostDisk {
                path: "/adata".into(),
                available_gib: 1200.0,
                total_gib: 3800.0,
            },
        ];
        sort_host_disks(&mut fallback_disks, None);
        assert_eq!(fallback_disks[0].path, "/adata");
        assert_eq!(fallback_disks[1].path, "/zdata");
        assert_eq!(fallback_disks[2].path, "/");
    }
}

/// #128: when each value was read. Every reading, account, balance and time here is made up.
#[cfg(test)]
mod reading_time_tests {
    use super::*;

    fn test_db() -> (tempfile::TempDir, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        for (peer, account, active) in [("agy", "default", 1), ("claude", "one", 1), ("claude", "two", 0), ("codex", "default", 1)] {
            conn.execute("INSERT INTO accounts(peer_id,account_id,is_active) VALUES(?1,?2,?3)", params![peer, account, active]).unwrap();
        }
        (tmp, conn)
    }
    /// `hours` after a fixed time in the past, far from the time the tests run.
    fn at(hours: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-02T03:04:05.678Z").unwrap().with_timezone(&Utc) + ChronoDuration::hours(hours)
    }
    fn iso(hours: i64) -> Option<String> { Some(observed_iso(at(hours))) }
    fn reading(weekly: Option<f64>, five_hour: Option<f64>, credits: Option<f64>, when: Option<DateTime<Utc>>) -> ParsedUsage {
        ParsedUsage {
            weekly_remaining_pct: weekly, five_hour_remaining_pct: five_hour, credits_balance: credits,
            source: "usage_cmd".to_string(), observed_at: when, credits_observed_at: when, ..Default::default()
        }
    }
    fn weekly(pct: f64, when: Option<DateTime<Utc>>) -> ParsedUsage { reading(Some(pct), None, None, when) }
    fn account(conn: &Connection, peer: &str, account: &str) -> AccountRecord {
        crate::accounts::list_accounts(conn, Some(peer)).unwrap().into_iter().find(|a| a.account_id == account).unwrap()
    }
    /// [weekly, 5-hour, credits], looked up the way the report does it.
    fn times(conn: &Connection, peer: &str, id: &str) -> [Option<String>; 3] {
        let a = account(conn, peer, id);
        [("weekly", a.weekly_remaining_pct), ("five_hour", a.five_hour_remaining_pct), ("credits", a.credits_balance)]
            .map(|(name, value)| observed_time(conn, &observed_key(peer, id, name), value).map(observed_iso))
    }
    fn count(conn: &Connection, sql: &str) -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() }
    /// Everything a reading can change.
    fn everything(conn: &Connection) -> Vec<String> {
        let mut out: Vec<String> = crate::accounts::list_accounts(conn, None).unwrap().iter().map(|a| format!("{a:?}")).collect();
        for sql in ["SELECT id || ' ' || peer_id || ' ' || created_at FROM usage_snapshots ORDER BY id",
            "SELECT key || ' ' || value FROM schema_meta ORDER BY key"] {
            out.extend(conn.prepare(sql).unwrap().query_map([], |r| r.get::<_, String>(0)).unwrap().map(|r| r.unwrap()));
        }
        out
    }

    #[test]
    fn a_five_hour_reading_13_hours_later_leaves_the_weekly_time() {
        let (_tmp, conn) = test_db();
        record_usage_snapshot(&conn, "agy", "default", &weekly(84.0, Some(at(0)))).unwrap();
        conn.execute("UPDATE accounts SET last_checked_at='2026-01-02T03:04:06Z'", []).unwrap();
        record_usage_snapshot(&conn, "agy", "default", &reading(None, Some(61.0), None, Some(at(13)))).unwrap();
        assert_eq!(times(&conn, "agy", "default"), [iso(0), iso(13), None], "the weekly value was not read again");
        let a = account(&conn, "agy", "default");
        assert_eq!((a.weekly_remaining_pct, a.five_hour_remaining_pct), (Some(84.0), Some(61.0)));
        assert_ne!(a.last_checked_at.as_deref(), Some("2026-01-02T03:04:06Z"), "last_checked_at still moves, as before");
    }

    #[test]
    fn only_the_values_in_a_reading_change_their_times() {
        let (_tmp, conn) = test_db();
        let save = |r: &ParsedUsage| record_usage_snapshot(&conn, "agy", "default", r).unwrap();
        save(&reading(Some(84.0), Some(61.0), Some(1200.0), Some(at(0))));
        assert_eq!(times(&conn, "agy", "default"), [iso(0), iso(0), iso(0)], "full");
        save(&weekly(83.0, Some(at(1))));
        assert_eq!(times(&conn, "agy", "default"), [iso(1), iso(0), iso(0)], "weekly only");
        save(&reading(None, Some(60.0), None, Some(at(2))));
        assert_eq!(times(&conn, "agy", "default"), [iso(1), iso(2), iso(0)], "5-hour only");
        let rows = count(&conn, "SELECT COUNT(*) FROM usage_snapshots");
        save(&reading(None, None, Some(1100.0), Some(at(3))));
        assert_eq!(times(&conn, "agy", "default"), [iso(1), iso(2), iso(3)], "credits only");
        assert_eq!(count(&conn, "SELECT COUNT(*) FROM usage_snapshots"), rows, "a credits-only change adds no row here");
        let resets = ParsedUsage { weekly_resets_at: Some("2026-01-09T00:00:00Z".into()), five_hour_resets_at: Some("2026-01-02T09:00:00Z".into()),
            ..reading(None, None, None, Some(at(4))) };
        save(&resets);
        assert_eq!(account(&conn, "agy", "default").weekly_resets_at, resets.weekly_resets_at);
        save(&ParsedUsage { secondary_pool_remaining_pct: Some(50.0), ..reading(None, None, None, Some(at(5))) });
        save(&reading(None, None, None, Some(at(6))));
        save(&reading(Some(f64::NAN), None, Some(f64::NAN), Some(at(7)))); // SQLite saves this as NULL, so the old value stays
        assert_eq!(times(&conn, "agy", "default"), [iso(1), iso(2), iso(3)], "resets only, secondary only, nothing, and NaN");
        assert_eq!(account(&conn, "agy", "default").weekly_remaining_pct, Some(83.0));
        save(&reading(None, None, Some(f64::INFINITY), Some(at(8))));
        assert_eq!(times(&conn, "agy", "default"), [iso(1), iso(2), None], "a saved value that is not finite has no time");
    }

    #[test]
    fn the_same_number_is_a_new_observation_and_its_time_never_goes_back() {
        let (_tmp, conn) = test_db();
        for (hours, expected) in [(Some(0), 0), (Some(1), 1), (None, 1), (Some(0), 1), (Some(2), 2)] {
            record_usage_snapshot(&conn, "agy", "default", &weekly(84.0, hours.map(at))).unwrap();
            assert_eq!(times(&conn, "agy", "default")[0], iso(expected), "after {hours:?}");
        }
        assert_eq!(count(&conn, "SELECT COUNT(*) FROM usage_snapshots"), 1, "the repeats must be the skipped kind");
    }

    #[test]
    fn a_late_value_takes_its_own_time_or_none_and_is_saved_as_before() {
        let (_tmp, conn) = test_db();
        let save = |r: &ParsedUsage| record_usage_snapshot(&conn, "agy", "default", r).unwrap();
        save(&weekly(84.0, Some(at(13))));
        save(&weekly(70.0, Some(at(0))));
        assert_eq!(times(&conn, "agy", "default")[0], iso(0), "not the newer time, and not the import time");
        save(&weekly(84.0, Some(at(13))));
        let late = ParsedUsage { source: "jsonl".into(), exhausted: true, weekly_resets_at: Some("2026-01-09T00:00:00Z".into()),
            ..reading(Some(0.0), None, Some(5.0), None) };
        save(&late);
        assert_eq!(times(&conn, "agy", "default"), [None, None, None], "no time of its own: not known");
        let a = account(&conn, "agy", "default");
        assert_eq!((a.weekly_remaining_pct, a.credits_balance, a.exhausted, a.source.as_deref(), a.weekly_resets_at),
            (Some(0.0), Some(5.0), true, Some("jsonl"), late.weekly_resets_at), "late readings are still saved as before");
        save(&weekly(0.0, None));
        assert_eq!(times(&conn, "agy", "default")[0], None, "a repeat with no time proves nothing");
    }

    #[test]
    fn each_source_gives_only_the_times_it_can_prove() {
        let now = at(0);
        let agy = parse_agy_usage("Models & Quota\nGEMINI MODELS\nWeekly Limit Remaining\n[██░] 61.50%\nRefreshes in 5d\nFive Hour Limit Remaining\n[██░] 72.25%\n", now).unwrap();
        let claude = parse_claude_usage("Current session\n10% used\nCurrent week (all models)\n38.5% used\n", now).unwrap();
        let bar = parse_status_bar_usage("codex", "GPT-6.2-Sol high · ~/example · Context 31% left · weekly 88% left · 5h 70% left\n", now).unwrap();
        for (name, r) in [("agy", agy), ("claude", claude), ("status bar", bar.clone())] {
            assert!(r.weekly_remaining_pct.is_some() && r.five_hour_remaining_pct.is_some(), "{name}");
            assert_eq!((r.observed_at, r.credits_observed_at), (Some(now), None), "{name}");
        }
        // Codex's two stale warnings, whole, wrapped and missing: /status never gives a time.
        for warning in ["", "Warning: limits may be stale - start new turn to refresh.", "Warning: limits may be\n  stale - run /status again\n  shortly."] {
            let r = parse_codex_usage(&format!("5h limit: 70% left\nWeekly limit: 88% left\nCredits: 1,200 credits\n{warning}\n"), now).unwrap();
            assert_eq!((r.source.as_str(), r.weekly_remaining_pct, r.credits_balance), ("usage_cmd", Some(88.0), Some(1200.0)));
            assert_eq!((r.observed_at, r.credits_observed_at), (None, None), "{warning:?}");
        }
        assert!(serde_json::to_value(&bar).unwrap().get("observed_at").is_none(), "JSON output must not change");
        // A screen's time is kept while the usage screen is being closed.
        let pane = "Settings  Status   Config   Usage   Stats\nCurrent week (all models)\n13% used\n";
        assert_eq!(new_usage_reading("claude", "❯ \n", pane, now).unwrap().observed_at, Some(now));

        // Session records, through the real import: some are old, and their event times are not reading times.
        let (tmp, conn) = test_db();
        record_usage_snapshot(&conn, "codex", "default", &bar).unwrap();
        record_usage_snapshot(&conn, "codex", "default", &reading(None, None, Some(1200.0), Some(at(0)))).unwrap();
        let path = tmp.path().join("rollout-example.jsonl");
        let mut lines = String::new();
        let mut import = |event: i64, limits: &str| {
            lines.push_str(&format!("{{\"timestamp\":\"{}\",\"payload\":{{\"type\":\"token_count\",\"rate_limits\":{limits}}}}}\n", observed_iso(at(event))));
            std::fs::write(&path, &lines).unwrap();
            assert_eq!(tail_codex_jsonl(&conn, "codex", "default", &path).unwrap().2, 1, "{limits}");
            times(&conn, "codex", "default")
        };
        let week = |used: f64| format!("\"primary\":{{\"used_percent\":{used:?},\"window_minutes\":10080}}");
        assert_eq!(import(5, &format!("{{{},\"credits\":{{\"balance\":\"1200\"}}}}", week(12.0))), [iso(0), iso(0), iso(0)], "the same values keep their times");
        assert_eq!(import(6, &format!("{{{},\"secondary\":null,\"credits\":null}}", week(12.0))), [iso(0), iso(0), iso(0)], "null is treated as left out");
        assert_eq!(import(7, &format!("{{{},\"credits\":{{\"balance\":\"1200\"}}}}", week(13.0))), [None, iso(0), iso(0)], "a different percentage");
        assert_eq!(import(-9, &format!("{{{},\"credits\":{{\"balance\":\"1150.5\"}}}}", week(13.0))), [None, iso(0), None], "a late record, and a different balance");
        let a = account(&conn, "codex", "default");
        assert_eq!((a.weekly_remaining_pct, a.credits_balance), (Some(87.0), Some(1150.5)));

        // A person's value has no reading time either.
        record_usage_snapshot(&conn, "codex", "default", &weekly(84.0, Some(at(1)))).unwrap();
        set_account_quota(&conn, "codex", "default", Some(84.0), None, None).unwrap();
        assert_eq!(times(&conn, "codex", "default")[..2], [iso(1), iso(0)]);
        set_account_quota(&conn, "codex", "default", Some(83.0), Some(70.0), None).unwrap();
        assert_eq!(times(&conn, "codex", "default")[..2], [None, iso(0)]);
    }

    #[test]
    fn a_heading_with_no_value_never_uses_another_sections_value() {
        let now = at(5);
        // (what, reading, weekly, 5-hour)
        for (name, parsed, weekly, five_hour) in [
            ("agy: no weekly value", parse_agy_usage("Models & Quota\nGEMINI MODELS\nWeekly Limit Remaining\nFive Hour Limit Remaining\n[██░] 72.25%\n", now), None, Some(72.25)),
            ("agy: no 5-hour value", parse_agy_usage("Models & Quota\nGEMINI MODELS\nWeekly Limit Remaining\n[██░] 61.5%\nFive Hour Limit Remaining\nCLAUDE AND GPT MODELS\nWeekly Limit Remaining\n[░░░] 9%\n", now), Some(61.5), None),
            ("agy: the other models first", parse_agy_usage("CLAUDE AND GPT MODELS\nWeekly Limit Remaining\n[░░░] 9%\nGEMINI MODELS\nFive Hour Limit Remaining\n[██░] 72.25%\n", now), None, Some(72.25)),
            ("claude: no session value", parse_claude_usage("Current session\nCurrent week (all models)\n40% used\n", now), Some(60.0), None),
            ("claude: no weekly value", parse_claude_usage("Current session\n10% used\nCurrent week (all models)\nCurrent week (Opus)\n95% used\n", now), None, Some(90.0)),
            ("claude: extra usage", parse_claude_usage("Current session\n10% used\nCurrent week (all models)\nExtra usage\n95% used\n", now), None, Some(90.0)),
            ("claude: only one model's week", parse_claude_usage("Current session\n10% used\nCurrent week (Opus)\n95% used\n", now), None, Some(90.0)),
            ("codex: a model's own rows", parse_codex_usage("│ Weekly limit: 61.5% left │\n│ Example-Model limit:     │\n│ 5h limit: 9% left │\n│ Weekly limit: 8% left │\n", now), Some(61.5), None),
            ("codex: a model's one row", parse_codex_usage("Example-Model Weekly limit: 8% left\n5h limit: 72.25% left\n", now), None, Some(72.25)),
        ] {
            let parsed = parsed.unwrap();
            assert_eq!((parsed.weekly_remaining_pct, parsed.five_hour_remaining_pct), (weekly, five_hour), "{name}");
            let (_tmp, conn) = test_db();
            record_usage_snapshot(&conn, "agy", "default", &reading(Some(84.0), Some(83.0), None, Some(at(0)))).unwrap();
            record_usage_snapshot(&conn, "agy", "default", &parsed).unwrap();
            let (saved, times) = (account(&conn, "agy", "default"), times(&conn, "agy", "default"));
            let kept = if weekly.is_none() { (saved.weekly_remaining_pct, &times[0]) } else { (saved.five_hour_remaining_pct, &times[1]) };
            assert_eq!(kept, (Some(if weekly.is_none() { 84.0 } else { 83.0 }), &iso(0)), "{name}: the value that wasn't shown must keep its time");
        }
    }

    /// agy's whole usage screen at 0%, in the layout of a real 80x50 screen. The account, reset time and credits are made up.
    const AGY_ZERO_SCREEN: &str = r#"└ Models & Quota

  Account: person@example.com

GEMINI MODELS
  Models within this group: Gemini 4 Neon, Gemini 4 Carbon, Gemini 4 Hydrogen, O

  Weekly Limit Remaining
    [░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░] 0.00%
    Refreshes in 1d 3h 22m

  Five Hour Limit Remaining
    Disabled: You have hit your weekly limit, the 5-hour limit does not currentl


CLAUDE AND GPT MODELS
  Models within this group: Claude Opus 5.5, Claude Sonnet 5.5

  Weekly Limit Remaining
    [██████████████████████████████████████████████████] 100.00%
    Quota available

  Five Hour Limit Remaining
    [██████████████████████████████████████████████████] 100.00%
    Quota available


  │Within each group, models share a weekly limit and a 5-hour limit. Quota is
  │consumed proportionally to the cost of the tokens. Thus, limits will last
  │longer with shorter tasks or using more cost-effective models. The 5-hour
  │limit smooths out aggregate demand to fairly distribute global capacity
  │across all users, while your weekly limit is tied directly to your individual
  │tier.

MODEL CREDITS
  Use your AI credits to fulfill model requests once you're out of quota.

  AI Credit Overages: Enabled
  Available AI Credits: 12345

  ↑/↓ Scroll · pgup/pgdown Page · ctrl+end Bottom · ctrl+home Top · esc Close
esc to cancel           Gemini 4 Neon · high · 1 subagent(s) · AI Credits: 12345
"#;

    fn agy_values(screen: &str) -> Option<(Option<f64>, Option<f64>)> {
        parse_agy_usage(screen, at(5)).map(|p| (p.weekly_remaining_pct, p.five_hour_remaining_pct))
    }

    /// Both groups have the same limit names. Without "GEMINI MODELS" alone on its row, no limit can be Gemini's.
    #[test]
    fn agy_limits_without_the_exact_gemini_heading_are_never_geminis() {
        let from = |row: usize| AGY_ZERO_SCREEN.lines().skip(row - 1).map(|l| format!("{l}\n")).collect::<String>();
        for (name, screen) in [
            ("only the bottom of the screen: the other group's 100%", from(19)),
            ("only the other group's heading, with limits above it", from(8)),
            ("only the other group's heading, with its limits above it too", format!("{}{}", from(19), from(16))),
            ("the name only in a sentence", AGY_ZERO_SCREEN.replace("GEMINI MODELS\n", "See GEMINI MODELS below\n")),
        ] {
            assert!(screen != AGY_ZERO_SCREEN && screen.contains("Limit Remaining"), "{name}");
            assert_eq!(agy_values(&screen), None, "{name}");
        }
    }

    /// A value comes only from its limit's own bar row, and never from a message, another limit, another group or credits.
    #[test]
    fn agy_values_come_only_from_a_limits_own_bar_row() {
        let zero = parse_agy_usage(AGY_ZERO_SCREEN, at(5)).unwrap();
        assert_eq!((zero.weekly_remaining_pct, zero.five_hour_remaining_pct, zero.five_hour_resets_at.as_ref()), (Some(0.0), None, None));
        let reset = (at(5) + ChronoDuration::minutes(27 * 60 + 22)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert_eq!((zero.weekly_resets_at.as_ref(), zero.exhausted, zero.credits_balance), (Some(&reset), true, None));
        let (top, rest) = AGY_ZERO_SCREEN.split_once("    Disabled: ").unwrap();
        let after = rest.split_once('\n').unwrap().1;
        let five_hour = |rows: &str| format!("{top}{rows}\n{after}");
        for message in ["    Disabled: you have used 100% of your weekly limit", "    100% of your weekly limit is used",
            "    Disabled: weekly limit reached\n    100%", "    Disabled: [██████████] 100%", "    Disabled\n    [██████████] 100.00%"] {
            assert_eq!(agy_values(&five_hour(message)), Some((Some(0.0), None)), "{message}");
        }
        assert_eq!(agy_values(&five_hour("    [███████░░░] 72.00%\n    Refreshes in 30m")), Some((Some(0.0), Some(72.0))), "a real row");
        // There is no real sample of a weekly limit with a message.
        let weekly = "GEMINI MODELS\n  Weekly Limit Remaining\n    Disabled: example\n\n  Five Hour Limit Remaining\n    [███████░░░] 72.00%\n\nCLAUDE AND GPT MODELS\n";
        assert_eq!(agy_values(weekly), Some((None, Some(72.0))));
        assert_eq!(parse_agy_usage(&AGY_ZERO_SCREEN.replace("12345", "0"), at(5)), Some(zero.clone()), "credits");
        assert_eq!(agy_values(&AGY_ZERO_SCREEN.replace("100.00%", "3.00%")), Some((Some(0.0), None)), "the other group");

        // Saving it changes only the weekly value. The older 5-hour value keeps its own time.
        let (_tmp, conn) = test_db();
        record_usage_snapshot(&conn, "agy", "default", &reading(Some(84.0), Some(83.0), None, Some(at(0)))).unwrap();
        record_usage_snapshot(&conn, "agy", "default", &zero).unwrap();
        let saved = account(&conn, "agy", "default");
        assert_eq!((saved.weekly_remaining_pct, saved.five_hour_remaining_pct, saved.credits_balance), (Some(0.0), Some(83.0), None));
        assert_eq!((saved.weekly_resets_at, saved.exhausted), (Some(reset), true));
        assert_eq!(times(&conn, "agy", "default"), [iso(5), iso(0), None]);
    }

    #[test]
    fn accounts_never_share_a_time() {
        let (_tmp, conn) = test_db();
        let save = |id: &str, r: &ParsedUsage| record_usage_snapshot(&conn, "claude", id, r).unwrap();
        save("one", &reading(Some(84.0), Some(61.0), Some(9.0), Some(at(0))));
        // The same numbers for the second account, after a switch.
        conn.execute("UPDATE accounts SET is_active=(account_id='two') WHERE peer_id='claude'", []).unwrap();
        save("two", &reading(Some(84.0), Some(61.0), Some(9.0), None));
        assert_eq!(times(&conn, "claude", "two"), [None, None, None], "the other account's times are not used");
        save("two", &reading(Some(84.0), Some(61.0), Some(9.0), Some(at(5))));
        assert_eq!(times(&conn, "claude", "one"), [iso(0), iso(0), iso(0)]);
        assert_eq!(times(&conn, "claude", "two"), [iso(5), iso(5), iso(5)]);
        // And back again, for another provider too.
        conn.execute("UPDATE accounts SET is_active=(account_id='one') WHERE peer_id='claude'", []).unwrap();
        record_usage_snapshot(&conn, "agy", "default", &weekly(84.0, Some(at(6)))).unwrap();
        assert_eq!((times(&conn, "claude", "one")[0].clone(), times(&conn, "claude", "two")[0].clone()), (iso(0), iso(5)));
        // Names that would be the same key if they were only joined.
        let mut keys: Vec<String> = [("a", "b:c"), ("a:b", "c"), ("a\",\"b", "c"), ("a", "b\",\"c"), ("a,b", "c"), ("a", "b,c")]
            .iter().map(|(peer, id)| observed_key(peer, id, "weekly")).collect();
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), 6);
        assert_eq!(observed_key("claude", "example-a", "weekly"), r#"usage.observed.v1:["claude","example-a","weekly"]"#);
    }

    #[test]
    fn an_account_that_is_not_active_gets_no_time() {
        let (_tmp, conn) = test_db();
        record_usage_snapshot(&conn, "claude", "two", &reading(Some(84.0), Some(61.0), Some(9.0), Some(at(0)))).unwrap();
        assert_eq!(account(&conn, "claude", "two").weekly_remaining_pct, Some(84.0), "the value is still saved as before");
        assert_eq!(times(&conn, "claude", "two"), [None, None, None]);
        record_usage_snapshot(&conn, "claude", "unknown", &weekly(84.0, Some(at(0)))).unwrap();
        assert_eq!(count(&conn, "SELECT COUNT(*) FROM schema_meta WHERE key LIKE 'usage.observed.%'"), 0);
    }

    #[test]
    fn the_status_bar_sets_a_time_only_for_a_peers_only_account() {
        let (_tmp, conn) = test_db();
        let bar = |pct: f64, hours: i64| ParsedUsage { source: "status_bar".into(), ..weekly(pct, Some(at(hours))) };
        let save = |r: &ParsedUsage| { record_usage_snapshot(&conn, "codex", "default", r).unwrap(); times(&conn, "codex", "default")[0].clone() };
        assert_eq!(save(&bar(88.0, 0)), iso(0));
        conn.execute("INSERT INTO accounts(peer_id,account_id,is_active) VALUES('codex','left-over',0)", []).unwrap();
        assert_eq!(save(&bar(88.0, 1)), iso(0), "the same value keeps its time");
        assert_eq!(save(&bar(87.0, 2)), None, "it could be the other account's value");
    }

    #[test]
    fn a_time_is_used_only_for_the_exact_value_it_was_saved_with() {
        let (tmp, conn) = test_db();
        let save = |r: &ParsedUsage| record_usage_snapshot(&conn, "agy", "default", r).unwrap();
        // An older program writes the value, its snapshot row and last_checked_at, but not the saved time.
        let older_program = |pct: f64| {
            conn.execute("UPDATE accounts SET weekly_remaining_pct=?1, last_checked_at=?2 WHERE peer_id='agy'", params![pct, now_iso()]).unwrap();
            conn.execute("INSERT INTO usage_snapshots(peer_id,account_id,weekly_remaining_pct,source,created_at) VALUES('agy','default',?1,'usage_cmd',?2)",
                params![pct, now_iso()]).unwrap();
        };
        older_program(84.0);
        assert_eq!(times(&conn, "agy", "default")[0], None, "an old row proves no time");
        save(&weekly(84.0, Some(at(0))));
        older_program(84.0);
        assert_eq!(times(&conn, "agy", "default")[0], iso(0), "the same value again does not look newer");
        older_program(84.00000000000001);
        assert_eq!(times(&conn, "agy", "default")[0], None, "even the last bit counts");
        older_program(60.0);
        assert_eq!(times(&conn, "agy", "default")[0], None, "a different value");
        older_program(84.0);
        assert_eq!(times(&conn, "agy", "default")[0], iso(0), "the known limit: changed and changed back, still the old time");
        // This program can see that the value had changed, so it doesn't bring the old time back.
        older_program(60.0);
        save(&weekly(84.0, None));
        assert_eq!(times(&conn, "agy", "default")[0], None);

        // Missing, deleted and invalid rows. A restart changes nothing, and the next real reading works again.
        let key = observed_key("agy", "default", "weekly");
        let bits = format!("{:016x}", 84.0f64.to_bits());
        save(&weekly(84.0, Some(at(1))));
        let reopened = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        assert_eq!(times(&reopened, "agy", "default")[0], iso(1), "after a restart");
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some("23"));
        for bad in ["", " ", "x", &bits, &format!("{bits} "), &format!("{bits} yesterday"), &format!("{bits} 2026-01-02"),
            "0 2026-01-02T03:04:05Z", "2026-01-02T03:04:05Z", "{}"] {
            set_meta(&conn, &key, bad).unwrap();
            assert_eq!(times(&conn, "agy", "default")[0], None, "{bad:?}");
            save(&weekly(84.0, None));
            assert_eq!(times(&conn, "agy", "default")[0], None, "{bad:?}");
        }
        // The bits must match exactly, also in upper or lower case. Those of 61.5 have letters.
        save(&weekly(61.5, Some(at(1))));
        let row = get_meta(&conn, &key).unwrap();
        let upper = row.replace("404ec00000000000", "404EC00000000000");
        assert_ne!(row, upper, "the changed row must really be different");
        set_meta(&conn, &key, &upper).unwrap();
        assert_eq!(times(&conn, "agy", "default")[0], None, "{upper:?}");
        save(&weekly(84.0, Some(at(2))));
        assert_eq!(times(&conn, "agy", "default")[0], iso(2));
        delete_meta(&conn, &key).unwrap();
        assert_eq!(times(&conn, "agy", "default")[0], None, "deleted");
    }

    #[test]
    fn a_failed_save_rolls_back_everything_and_later_saves_work() {
        for (name, trigger) in [
            ("snapshot row", "BEFORE INSERT ON usage_snapshots WHEN NEW.peer_id='claude'"),
            ("last time row", "BEFORE INSERT ON schema_meta WHEN NEW.key='usage.observed.v1:[\"claude\",\"one\",\"credits\"]'"),
        ] {
            let (_tmp, conn) = test_db();
            record_usage_snapshot(&conn, "claude", "one", &reading(Some(84.0), Some(61.0), Some(9.0), Some(at(0)))).unwrap();
            let before = everything(&conn);
            conn.execute_batch(&format!("CREATE TRIGGER fixture {trigger} BEGIN SELECT RAISE(ABORT,'fixture rejected save'); END;")).unwrap();
            let next = reading(Some(0.0), Some(50.0), Some(8.0), Some(at(1)));

            // With no transaction open.
            assert!(record_usage_snapshot(&conn, "claude", "one", &next).unwrap_err().to_string().contains("fixture rejected save"), "{name}");
            assert_eq!(everything(&conn), before, "{name}: part of the failed reading was kept");
            assert!(conn.is_autocommit(), "{name}: the transaction was left open");

            // Inside a caller's transaction: only the reading is undone, and the caller decides about the rest.
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
            set_meta(&tx, "fixture.outer", "kept").unwrap();
            let in_outer = everything(&tx);
            assert!(record_usage_snapshot(&tx, "claude", "one", &next).is_err(), "{name}");
            assert_eq!(everything(&tx), in_outer, "{name}: part of the failed reading was kept in the caller's transaction");
            tx.commit().unwrap();
            assert_eq!(get_meta(&conn, "fixture.outer").as_deref(), Some("kept"), "{name}");
            delete_meta(&conn, "fixture.outer").unwrap();
            assert_eq!(everything(&conn), before, "{name}");

            // Another coordinator's reading on the same connection still works.
            record_usage_snapshot(&conn, "agy", "default", &weekly(70.0, Some(at(2)))).unwrap();
            assert_eq!(times(&conn, "agy", "default")[0], iso(2), "{name}");

            // A caller that rolls back undoes a good reading too.
            conn.execute_batch("DROP TRIGGER fixture").unwrap();
            let before = everything(&conn);
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
            record_usage_snapshot(&tx, "claude", "one", &next).unwrap();
            assert_ne!(everything(&tx), before, "{name}");
            drop(tx);
            assert_eq!(everything(&conn), before, "{name}");
            record_usage_snapshot(&conn, "claude", "one", &next).unwrap();
            assert_eq!(times(&conn, "claude", "one"), [iso(1), iso(1), iso(1)], "{name}");
        }
    }

    /// Two writers and a reader, each with its own connection. Each value has one possible time, so a mix would show.
    #[test]
    fn two_writers_never_mix_values_and_times() {
        let (tmp, conn) = test_db();
        let path = tmp.path().join("test.db");
        // Every value has a time from the start, so a missing one always means that a value and its time were mixed up.
        record_usage_snapshot(&conn, "agy", "default", &reading(Some(1.0), Some(1.0), Some(1.0), Some(at(0)))).unwrap();
        let start = std::sync::Arc::new(std::sync::Barrier::new(3));
        let writers: Vec<_> = (0..2).map(|w| {
            let (conn, start) = (crate::db::open_db(&path).unwrap(), start.clone());
            thread::spawn(move || {
                start.wait();
                for i in 0..60i64 {
                    let n = 2 * i + w;
                    let value = 1.0 + n as f64 / 2.0;
                    record_usage_snapshot(&conn, "agy", "default", &reading(Some(value), Some(value), Some(value), Some(at(n)))).unwrap();
                }
            })
        }).collect();
        // The report's own read, as the API uses it.
        let check = |conn: &Connection| {
            let (a, times) = accounts_with_times(conn, "agy").unwrap().remove(0);
            for (value, time) in [a.weekly_remaining_pct, a.five_hour_remaining_pct, a.credits_balance].into_iter().zip(times) {
                let value = value.unwrap();
                assert_eq!(time, iso(((value - 1.0) * 2.0) as i64), "{value} must be read with its own time");
            }
            assert!(conn.is_autocommit(), "the read must not leave a transaction open");
        };
        start.wait();
        while writers.iter().any(|w| !w.is_finished()) { check(&conn); }
        for w in writers { w.join().unwrap(); }
        check(&conn);
    }
}
