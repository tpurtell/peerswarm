use crate::config::Workspace;
use crate::db::{append_swarm_log, delete_meta, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::models::{now_iso, AccountRecord, GpuSnapshotRecord, SubagentRecord};
use crate::tmux::{self, PaneProcess};
use anyhow::{bail, Result};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, FixedOffset, Local, NaiveDate, NaiveTime, TimeZone, Utc};
use regex::Regex;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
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
    /// agy's or Claude's credits, if its checked usage screen showed them. For display only.
    #[serde(skip)]
    pub paid: Option<PaidReading>,
}

/// agy's or Claude's credits, as a screen showed them. Only for display. It is never `credits_balance`, and quota,
/// routing, alerts and account choice never use it. Saved as it is, for one account, with its own time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PaidReading {
    Balance { amount: u64, unit: String, source: String, observed_at: String },
    /// `limit` may be a spending limit, so it is never saved as a balance.
    Spending { spent: f64, limit: f64, unit: String, source: String, observed_at: String, reset_at: Option<String> },
}

impl PaidReading {
    fn observed_at(&self) -> Option<DateTime<Utc>> {
        let (Self::Balance { observed_at, .. } | Self::Spending { observed_at, .. }) = self;
        DateTime::parse_from_rfc3339(observed_at).ok().map(|at| at.with_timezone(&Utc))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PaidUsageView {
    /// Always "unknown": an amount does not show whether credits are being used.
    pub state: &'static str,
    #[serde(flatten)]
    pub reading: PaidReading,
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
    /// The last credits reading, with its own time, however old it is. Missing if there has never been one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paid_usage: Option<PaidUsageView>,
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
    pub usd_1h: f64,
    pub usd_24h: f64,
    pub usd_7d: f64,
    pub empirical_tokens_per_pct: Option<f64>,
    pub empirical_usd_per_pct: Option<f64>,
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
pub struct PoolPacingSummary {
    pub target_reserve_pct: f64,
    pub pace_multiplier: f64,
    pub next_reset_hours: Option<f64>,
    pub pool_usable_above_reserve_pct: f64,
    pub sustainable_rate_pct_per_hr: Option<f64>,
    pub clearing_rate_pct_per_hr: Option<f64>,
    pub target_rate_pct_per_hr: Option<f64>,
    pub actual_rate_pct_per_hr: Option<f64>,
    pub target_usd_per_hr: Option<f64>,
    pub actual_usd_per_hr: Option<f64>,
    pub confidence: f64,
    pub projected_min_remaining_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projected_unused_pct: Option<f64>,
    pub projected_excess_above_reserve_pct: Option<f64>,
    pub projected_waste_at_next_reset_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projected_breach_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projected_surplus_reset_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_runway_hours: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_runway_reset_hours: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_pace_delta_pct: Option<f64>,
    pub throttle_mode: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct UsageProbeStatus {
    /// "watching" (waiting for an idle empty prompt) or "probing" (actively reading usage right now).
    pub state: String,
    /// "auto" or "manual"
    pub source: String,
    /// ISO-8601 timestamp when watching or probing began
    pub since: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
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
    pub throttle_override: bool,
    pub execution_bias: crate::schedule::BudgetExecutionBias,
    pub standby_accounts_ready: usize,
    pub routing_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pacing: Option<PoolPacingSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage_probe: Option<UsageProbeStatus>,
    pub tokens_1h: i64,
    pub tokens_24h: i64,
    pub tokens_7d: i64,
    pub usd_1h: f64,
    pub usd_24h: f64,
    pub usd_7d: f64,
    pub accounts: Vec<AccountBudgetView>,
}

/// Official API-equivalent per-million-token pricing (USD) used to convert raw
/// `(input, cache_read, cache_write, output)` token buckets into dollar burn so
/// quota velocity and charts weight expensive output/cache-write turns properly
/// against cheap cache-read turns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ModelPricing {
    pub input_per_mtok: f64,
    pub cache_read_per_mtok: f64,
    pub cache_write_per_mtok: f64,
    pub output_per_mtok: f64,
}

/// Look up API-equivalent per-million-token pricing (USD) for `(peer_id, model)`.
/// Falls back to `peer_default_model` (e.g. when Codex logs `"codex"` or Agy logs `"agy"`),
/// then to the vendor default.
pub fn pricing_for_model(
    peer_id: &str,
    model: &str,
    peer_default_model: Option<&str>,
) -> ModelPricing {
    let raw = model.trim();
    let effective = if raw.is_empty()
        || raw.eq_ignore_ascii_case("codex")
        || raw.eq_ignore_ascii_case("agy")
        || raw.eq_ignore_ascii_case("claude")
        || raw.eq_ignore_ascii_case("grok")
    {
        peer_default_model.unwrap_or(raw)
    } else {
        raw
    };
    let m = effective.to_ascii_lowercase();
    if m.contains("fable") {
        ModelPricing { input_per_mtok: 8.0, cache_read_per_mtok: 0.20, cache_write_per_mtok: 10.0, output_per_mtok: 40.0 }
    } else if m.contains("opus") {
        ModelPricing { input_per_mtok: 4.0, cache_read_per_mtok: 0.20, cache_write_per_mtok: 5.0, output_per_mtok: 20.0 }
    } else if m.contains("sonnet") {
        ModelPricing { input_per_mtok: 2.0, cache_read_per_mtok: 0.10, cache_write_per_mtok: 2.5, output_per_mtok: 10.0 }
    } else if m.contains("haiku-5") || m.contains("haiku-latest") {
        ModelPricing { input_per_mtok: 0.10, cache_read_per_mtok: 0.01, cache_write_per_mtok: 0.125, output_per_mtok: 0.50 }
    } else if m.contains("haiku") {
        ModelPricing { input_per_mtok: 1.0, cache_read_per_mtok: 0.10, cache_write_per_mtok: 1.25, output_per_mtok: 5.0 }
    } else if m.contains("astra") {
        ModelPricing { input_per_mtok: 8.0, cache_read_per_mtok: 0.40, cache_write_per_mtok: 8.0, output_per_mtok: 40.0 }
    } else if m.contains("luna") {
        ModelPricing { input_per_mtok: 0.10, cache_read_per_mtok: 0.01, cache_write_per_mtok: 0.125, output_per_mtok: 0.50 }
    } else if m.contains("terra") {
        ModelPricing { input_per_mtok: 1.0, cache_read_per_mtok: 0.05, cache_write_per_mtok: 1.25, output_per_mtok: 5.0 }
    } else if m.contains("sol") {
        ModelPricing { input_per_mtok: 2.0, cache_read_per_mtok: 0.10, cache_write_per_mtok: 2.0, output_per_mtok: 10.0 }
    } else if m.contains("hydrogen") || m.contains("helium") {
        ModelPricing { input_per_mtok: 1.5, cache_read_per_mtok: 0.075, cache_write_per_mtok: 1.5, output_per_mtok: 7.5 }
    } else if m.contains("neon") || m.contains("carbon") || m.contains("grok-5") || m.contains("grok-4") {
        ModelPricing { input_per_mtok: 3.0, cache_read_per_mtok: 0.15, cache_write_per_mtok: 3.0, output_per_mtok: 15.0 }
    } else if m.contains("inkling-2-mini") {
        ModelPricing { input_per_mtok: 0.06, cache_read_per_mtok: 0.012, cache_write_per_mtok: 0.0, output_per_mtok: 0.24 }
    } else if m.contains("inkling-2-small") {
        ModelPricing { input_per_mtok: 0.15, cache_read_per_mtok: 0.03, cache_write_per_mtok: 0.0, output_per_mtok: 0.50 }
    } else if m.contains("deepseek") {
        ModelPricing { input_per_mtok: 0.28, cache_read_per_mtok: 0.028, cache_write_per_mtok: 0.28, output_per_mtok: 0.42 }
    } else if m.contains("navie") || m.contains("naive") {
        ModelPricing { input_per_mtok: 0.50, cache_read_per_mtok: 0.05, cache_write_per_mtok: 0.50, output_per_mtok: 2.0 }
    } else {
        match peer_id.to_ascii_lowercase().as_str() {
            "claude" => ModelPricing { input_per_mtok: 4.0, cache_read_per_mtok: 0.20, cache_write_per_mtok: 5.0, output_per_mtok: 20.0 },
            "agy" => ModelPricing { input_per_mtok: 3.0, cache_read_per_mtok: 0.15, cache_write_per_mtok: 3.0, output_per_mtok: 15.0 },
            "codex" => ModelPricing { input_per_mtok: 2.0, cache_read_per_mtok: 0.10, cache_write_per_mtok: 2.0, output_per_mtok: 10.0 },
            "grok" => ModelPricing { input_per_mtok: 3.0, cache_read_per_mtok: 0.15, cache_write_per_mtok: 3.0, output_per_mtok: 15.0 },
            _ => ModelPricing { input_per_mtok: 2.0, cache_read_per_mtok: 0.10, cache_write_per_mtok: 2.5, output_per_mtok: 10.0 },
        }
    }
}

/// Convert disjoint billable token buckets (`input` excluding cached, `cache_read`,
/// `cache_write`, and `output` including thinking/reasoning) into API-equivalent USD.
pub fn token_cost_usd(
    peer_id: &str,
    model: &str,
    peer_default_model: Option<&str>,
    input_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
    output_tokens: i64,
) -> f64 {
    let p = pricing_for_model(peer_id, model, peer_default_model);
    ((input_tokens.max(0) as f64) * p.input_per_mtok
        + (cache_read_tokens.max(0) as f64) * p.cache_read_per_mtok
        + (cache_write_tokens.max(0) as f64) * p.cache_write_per_mtok
        + (output_tokens.max(0) as f64) * p.output_per_mtok)
        / 1_000_000.0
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
    /// Every queued lease ticket, whatever it waits on.
    pub queued_hw_tickets: usize,
    pub oldest_queued_hw_mins: Option<i64>,
    /// GPU/Spark backlog pressure (`low`/`elevated`/`high`), from GPU/Spark waiters only (#708).
    /// Only this suppresses GPU/Spark dispatch advice.
    pub hw_queue_pressure: String,
    /// Queued tickets asking for at least one local RTX `gpuN` or Spark lock
    /// (see `schedule::is_gpu_spark_backlog_ticket`).
    pub queued_gpu_spark_tickets: usize,
    pub oldest_queued_gpu_spark_mins: Option<i64>,
    /// Waiter count per GPU/Spark lock asked for by those tickets.
    pub queued_gpu_spark_by_lock: BTreeMap<String, usize>,
    /// Queued tickets asking only for gate/build locks (`export-mem`, `build`, `cpu-gate`,
    /// `maxq-build`, `maxq`, ...). Reported, but never treated as a GPU/Spark backlog.
    pub queued_gate_build_tickets: usize,
    pub oldest_queued_gate_build_mins: Option<i64>,
    pub queued_gate_build_by_lock: BTreeMap<String, usize>,
    pub gate_build_queue_pressure: String,
}

/// Queue pressure for one waiter class: `high` at `max_queued` waiters or a 45m-old waiter,
/// `elevated` at 2 waiters or a 20m-old waiter, else `low`.
fn lock_queue_pressure(queued: usize, oldest_mins: Option<i64>, max_queued: usize) -> String {
    let oldest = oldest_mins.unwrap_or(0);
    if queued >= max_queued || oldest >= 45 {
        "high".to_string()
    } else if queued >= 2 || oldest >= 20 {
        "elevated".to_string()
    } else {
        "low".to_string()
    }
}

/// `gpu0=2, sparks=1` style summary of a per-lock waiter map.
pub fn fmt_lock_counts(by_lock: &BTreeMap<String, usize>) -> String {
    by_lock
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UtilityAreaUsage {
    pub area: String,
    pub label: String,
    pub calls: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
    pub cache_hit_pct: Option<f64>,
    pub cost_usd: f64,
    pub share_pct: f64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UtilityUsageReport {
    pub window_hours: u64,
    pub total_calls: i64,
    pub total_tokens: i64,
    pub total_input_tokens: i64,
    pub total_cache_read_tokens: i64,
    pub total_output_tokens: i64,
    pub overall_cache_hit_pct: Option<f64>,
    pub total_cost_usd: f64,
    pub openrouter_deepseek_cost_usd: f64,
    pub official_deepseek_cost_usd: f64,
    pub has_unmetered_history: bool,
    pub areas: Vec<UtilityAreaUsage>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct OpenRouterModelUsage {
    pub model: String,
    pub sources: Vec<String>,
    pub calls: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub output_tokens: i64,
    pub cache_hit_pct: Option<f64>,
    pub cost_usd: f64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct OpenRouterHourlyBucket {
    pub hour: String,
    pub calls: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
    pub cost_usd: f64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct OpenRouterUsageReport {
    pub window_hours: u64,
    pub snapshot_at: Option<String>,
    /// Last successful endpoint readings, not the time of the most recent unrelated poll.
    pub key_observed_at: Option<String>,
    pub credits_observed_at: Option<String>,
    pub key_refreshed: bool,
    pub credits_refreshed: bool,
    pub key_usage_daily_usd: Option<f64>,
    pub key_usage_weekly_usd: Option<f64>,
    pub byok_usage_daily_usd: Option<f64>,
    pub byok_usage_weekly_usd: Option<f64>,
    pub byok_usage_monthly_usd: Option<f64>,
    pub credits_remaining_usd: Option<f64>,
    pub total_24h_calls: i64,
    pub total_24h_input_tokens: i64,
    pub total_24h_cache_read_tokens: i64,
    pub total_24h_cache_write_tokens: i64,
    pub total_24h_output_tokens: i64,
    pub total_24h_cost_usd: f64,
    pub overall_cache_hit_pct: Option<f64>,
    pub models: Vec<OpenRouterModelUsage>,
    pub hourly: Vec<OpenRouterHourlyBucket>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BudgetReport {
    pub generated_at: String,
    pub usage_probe_interval_secs: u64,
    pub standby_probe_interval_secs: u64,
    pub total_monthly_usd: f64,
    pub peers: Vec<PeerBudgetSummary>,
    pub cluster: ClusterUtilization,
    pub recommendations: Vec<String>,
    pub utility_usage: UtilityUsageReport,
    pub openrouter_usage: OpenRouterUsageReport,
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

/// Parse `agy usage --json` (or `agy2 usage --json`) non-interactive JSON output.
/// Extracts high-precision weekly & 5-hour Gemini remaining fractions and exact RFC3339 reset times,
/// plus optional secondary Claude/GPT weekly remaining fraction. Ignores Unix-epoch sentinel dates.
pub fn parse_agy_usage_json(raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let cleaned = tmux::strip_ansi(raw);
    let start = cleaned.find('{')?;
    let end = cleaned.rfind('}')?;
    if end < start {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(&cleaned[start..=end]).ok()?;
    let status_ok = v
        .get("status")
        .and_then(|s| s.as_str())
        .map(|s| s.eq_ignore_ascii_case("success"))
        .unwrap_or(false);
    let cmd = v.get("command")?;
    let is_usage = cmd
        .get("name")
        .and_then(|s| s.as_str())
        .map(|s| s.eq_ignore_ascii_case("usage"))
        .unwrap_or(false);
    if !status_ok && !is_usage {
        return None;
    }
    let groups = cmd
        .get("data")
        .and_then(|d| d.get("groups"))
        .and_then(|g| g.as_array())?;

    let parse_reset = |bucket: &serde_json::Value| -> Option<String> {
        let raw_ts = bucket.get("reset_time").and_then(|x| x.as_str())?.trim();
        if raw_ts.is_empty() {
            return None;
        }
        let dt = DateTime::parse_from_rfc3339(raw_ts).ok()?.with_timezone(&Utc);
        if dt.year() <= 1971 {
            return None;
        }
        Some(dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    };
    let parse_pct = |bucket: &serde_json::Value| -> Option<f64> {
        let frac = bucket.get("remaining_fraction").and_then(|x| x.as_f64())?;
        if !frac.is_finite() {
            return None;
        }
        Some(((frac * 10000.0).round() / 100.0).clamp(0.0, 100.0))
    };

    let mut out = ParsedUsage {
        source: "usage_cmd".to_string(),
        observed_at: Some(now),
        ..Default::default()
    };

    for group in groups {
        let gname = group
            .get("name")
            .and_then(|n| n.as_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        let Some(buckets) = group.get("buckets").and_then(|b| b.as_array()) else {
            continue;
        };
        if gname.contains("gemini") {
            for b in buckets {
                let bid = b
                    .get("id")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let win = b
                    .get("window")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if win == "weekly" || bid.contains("weekly") {
                    if let Some(pct) = parse_pct(b) {
                        out.weekly_remaining_pct = Some(pct);
                        out.weekly_resets_at = parse_reset(b);
                    }
                } else if win == "5h" || bid.contains("5h") {
                    if let Some(pct) = parse_pct(b) {
                        out.five_hour_remaining_pct = Some(pct);
                        out.five_hour_resets_at = parse_reset(b);
                    }
                }
            }
        } else if gname.contains("claude") || gname.contains("gpt") {
            for b in buckets {
                let bid = b
                    .get("id")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let win = b
                    .get("window")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if win == "weekly" || bid.contains("weekly") {
                    if let Some(pct) = parse_pct(b) {
                        out.secondary_pool_remaining_pct = Some(pct);
                    }
                }
            }
        }
    }

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

/// Run `<exe> usage --json` non-interactively with bounded timeout for an `agy` account (`agy` / `agy2`).
/// Returns `None` cleanly if the binary does not support `usage --json`, exits non-zero, or times out.
fn probe_agy_cli_usage_json(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
    timeout: Duration,
) -> Option<ParsedUsage> {
    if peer_cfg.cli != "agy" {
        return None;
    }
    // Never shell out to the host machine's real `agy` CLI during isolated tmux integration tests
    // unless a test explicitly configured a fake executable path.
    if crate::tmux::is_test_tmux_isolation_active()
        && acc.executable.is_none()
        && peer_cfg.executable.is_none()
    {
        return None;
    }
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let exe = acc
        .executable
        .as_deref()
        .or(peer_cfg.executable.as_deref())
        .unwrap_or("agy");
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["usage", "--json"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .env_remove("TMUX")
        .env_remove("TMUX_TMPDIR")
        .env_remove("PEERSWARM_TMUX_SOCKET");
    for (k, v) in &peer_cfg.env {
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    for k in &acc.unset_env {
        cmd.env_remove(k);
    }
    if peer_cfg.cli == "grok"
        && !peer_cfg.env.contains_key("GROK_HOME")
        && !acc.env.contains_key("GROK_HOME")
    {
        if let Some(ref pdir) = acc.profile_dir {
            if !pdir.trim().is_empty() {
                cmd.env("GROK_HOME", expand_standby_env_value(pdir, &home));
            }
        }
    }
    for (k, v) in &acc.env {
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    let mut child = cmd.spawn().ok()?;
    let stdout = child.stdout.take()?;
    let reader = thread::spawn(move || {
        use std::io::Read;
        let mut buf = String::new();
        let mut r = stdout.take(256 * 1024);
        let _ = r.read_to_string(&mut buf);
        buf
    });

    let started = std::time::Instant::now();
    let mut succeeded = false;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                succeeded = status.success();
                break;
            }
            Ok(None) => {
                if started.elapsed() >= timeout {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
        }
    }
    let raw = reader.join().ok()?;
    if !succeeded {
        return None;
    }
    parse_agy_usage_json(&raw, Utc::now())
}

/// Non-interactive CLI quota refresh (`<exe> usage --json`) for a specific `agy` account when
/// it is currently active. Persists atomically only if `account_id` is still active.
pub(crate) fn probe_agy_cli_usage_for_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<Option<ParsedUsage>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    if peer_cfg.cli != "agy" {
        return Ok(None);
    }
    let Some(acc) = peer_cfg.find_account(account_id) else {
        return Ok(None);
    };
    let Some(parsed) = probe_agy_cli_usage_json(peer_cfg, &acc, Duration::from_secs(15)) else {
        return Ok(None);
    };
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id {
        return Ok(None);
    }
    record_usage_snapshot_at(&tx, peer_id, account_id, &parsed, now_iso())?;
    let _ = log_event(
        &tx,
        "usage.probe",
        peer_id,
        &format!(
            "Usage CLI probe {}[{}]: weekly={} 5h={}",
            peer_id,
            account_id,
            fmt_opt_pct(parsed.weekly_remaining_pct),
            fmt_opt_pct(parsed.five_hour_remaining_pct),
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "account_id": account_id,
            "weekly_remaining_pct": parsed.weekly_remaining_pct,
            "five_hour_remaining_pct": parsed.five_hour_remaining_pct,
            "weekly_resets_at": parsed.weekly_resets_at,
            "source": "agy_usage_json",
        })),
    );
    tx.commit()?;
    let _ = set_meta(conn, &agy_check_key(peer_id), &now_iso());
    let _ = delete_meta(conn, &agy_sign_key(peer_id));
    let _ = clear_pending_usage_refresh(conn, peer_id);
    Ok(Some(parsed))
}

/// Out-of-band CLI quota refresh for an active `agy` peer (zero keystrokes, works whether idle
/// or busy). Respects `AGY_CHECK_SECS` normally, tightens to `LOW_QUOTA_REPROBE_SECS` (5m)
/// when `<= 2%` left, or `QUOTA_EXHAUSTED_REPROBE_SECS` (2m) when the pane shows
/// `quota_exhausted` before numerical depletion is confirmed; manual pending refreshes bypass it.
pub fn probe_agy_active_cli_usage(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<Option<ParsedUsage>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    if peer_cfg.cli != "agy" {
        return Ok(None);
    }
    let pending = has_pending_usage_refresh(conn, peer_id);
    let now = Utc::now();
    let (cadence_secs, urgent) = active_usage_probe_cadence(ws, conn, peer_id, now);
    let agy_cooldown = if urgent { cadence_secs } else { AGY_CHECK_SECS };
    if !pending && meta_time_within_at(conn, &agy_check_key(peer_id), agy_cooldown, now) {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    probe_agy_cli_usage_for_account(ws, conn, peer_id, &account_id)
}

/// Operator-triggered zero-keystroke refresh for `agy` via `<exe> usage --json`.
/// Returns `Ok(None)` when the peer is not `agy` or the CLI subcommand is unavailable, allowing
/// callers to fall back to the interactive tmux `/usage` flow.
pub fn try_refresh_agy_cli_budget(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<Option<BudgetRefreshOutcome>> {
    use BudgetRefreshOutcome::*;
    let Some(peer) = ws.config.peers.get(peer_id) else {
        return Ok(Some(UnknownPeer));
    };
    if peer.cli != "agy" {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    let Some(acc) = peer.find_account(&account_id) else {
        return Ok(None);
    };
    let cooldown_key = format!("budget.refresh.{peer_id}");
    if let Some(last) = get_meta(conn, &cooldown_key)
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
    {
        let remaining = 30 - (Utc::now() - last.with_timezone(&Utc)).num_seconds();
        if remaining > 0 {
            return Ok(Some(RateLimited {
                retry_after_secs: remaining.min(30),
            }));
        }
    }
    let epoch = begin_usage_probe(ws, peer_id, "manual", Some("Refreshing usage via CLI…"));
    let parsed = probe_agy_cli_usage_json(peer, &acc, Duration::from_secs(15));
    if is_usage_probe_cancelled(ws, peer_id, epoch) {
        return Ok(Some(ScreenChanged));
    }
    let Some(reading) = parsed else {
        clear_usage_probe_status(ws, peer_id);
        return Ok(None);
    };
    let read_at = now_iso();
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id {
        clear_usage_probe_status(ws, peer_id);
        return Ok(Some(NoReading));
    }
    record_usage_snapshot_at(&tx, peer_id, &account_id, &reading, read_at)?;
    let (observed_at, exhausted): (String, bool) = tx.query_row(
        "SELECT last_checked_at, exhausted FROM accounts WHERE peer_id=?1 AND account_id=?2",
        params![peer_id, account_id],
        |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)),
    )?;
    log_event(
        &tx,
        "usage.refresh",
        "operator",
        &format!("Refreshed usage for {peer_id}[{account_id}] (usage --json)"),
        None,
    )?;
    tx.commit()?;
    let _ = set_meta(
        conn,
        &cooldown_key,
        &Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
    );
    let _ = set_meta(conn, &agy_check_key(peer_id), &now_iso());
    let _ = delete_meta(conn, &agy_sign_key(peer_id));
    let _ = clear_pending_usage_refresh(conn, peer_id);
    clear_usage_probe_status(ws, peer_id);
    Ok(Some(Refreshed {
        account_id,
        observed_at,
        reading,
        exhausted,
    }))
}

fn grok_check_key(peer_id: &str) -> String {
    format!("usage.grok_check_at.{peer_id}")
}

/// Resolve the `GROK_HOME` directory for a configured `grok` peer/account (`GROK_HOME` env ->
/// `account.profile_dir` -> `~/.grok`).
pub(crate) fn grok_profile_dir_for_account(
    home: &Path,
    peer_cfg: &crate::config::PeerConfig,
    acc: Option<&crate::config::AccountConfig>,
) -> PathBuf {
    if let Some(a) = acc {
        if let Some(v) = a.env.get("GROK_HOME").filter(|s| !s.trim().is_empty()) {
            return expand_tilde_path(&expand_standby_env_value(v, home), home);
        }
        if let Some(ref p) = a.profile_dir {
            if !p.trim().is_empty() {
                return expand_tilde_path(&expand_standby_env_value(p, home), home);
            }
        }
    }
    if let Some(v) = peer_cfg.env.get("GROK_HOME").filter(|s| !s.trim().is_empty()) {
        return expand_tilde_path(&expand_standby_env_value(v, home), home);
    }
    home.join(".grok")
}

/// Parse `grok usage --json` output into a `ParsedUsage` reading.
/// Format (`grok 2.0.31 [unified]`):
/// `{"status":"ok","plan":"Ultra","period":"weekly","usedPercent":0.009,"resetsAt":"2027-01-07T22:54:42Z",...}`
pub fn parse_grok_usage_json(raw: &str, now: DateTime<Utc>) -> Option<ParsedUsage> {
    let cleaned = tmux::strip_ansi(raw);
    let start = cleaned.find('{')?;
    let end = cleaned.rfind('}')?;
    if end < start {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(&cleaned[start..=end]).ok()?;
    if let Some(status) = v.get("status").and_then(|s| s.as_str()) {
        if !status.eq_ignore_ascii_case("ok") {
            return None;
        }
    }
    let used_pct = v.get("usedPercent").and_then(|x| x.as_f64())?;
    if !used_pct.is_finite() || used_pct < 0.0 {
        return None;
    }
    let remaining_pct = (((100.0 - used_pct) * 100.0).round() / 100.0).clamp(0.0, 100.0);
    let resets_at = v
        .get("resetsAt")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .filter(|dt| dt.year() > 1971)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));

    let out = ParsedUsage {
        source: "grok_usage_json".to_string(),
        observed_at: Some(now),
        weekly_remaining_pct: Some(remaining_pct),
        weekly_resets_at: resets_at,
        exhausted: remaining_pct <= 0.5,
        ..Default::default()
    };
    Some(out)
}

/// Run `<exe> usage --json` non-interactively with bounded timeout for a `grok` account.
fn probe_grok_cli_usage_json(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
    timeout: Duration,
) -> Option<ParsedUsage> {
    if peer_cfg.cli != "grok" {
        return None;
    }
    if crate::tmux::is_test_tmux_isolation_active()
        && acc.executable.is_none()
        && peer_cfg.executable.is_none()
    {
        return None;
    }
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let exe = acc
        .executable
        .as_deref()
        .or(peer_cfg.executable.as_deref())
        .unwrap_or("grok");
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["usage", "--json"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .env_remove("TMUX")
        .env_remove("TMUX_TMPDIR")
        .env_remove("PEERSWARM_TMUX_SOCKET");
    for (k, v) in &peer_cfg.env {
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    for k in &acc.unset_env {
        cmd.env_remove(k);
    }
    if !peer_cfg.env.contains_key("GROK_HOME") && !acc.env.contains_key("GROK_HOME") {
        if let Some(ref pdir) = acc.profile_dir {
            if !pdir.trim().is_empty() {
                cmd.env("GROK_HOME", expand_standby_env_value(pdir, &home));
            }
        }
    }
    for (k, v) in &acc.env {
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    let mut child = cmd.spawn().ok()?;
    let stdout = child.stdout.take()?;
    let reader = thread::spawn(move || {
        use std::io::Read;
        let mut buf = String::new();
        let mut r = stdout.take(256 * 1024);
        let _ = r.read_to_string(&mut buf);
        buf
    });

    let started = std::time::Instant::now();
    let mut succeeded = false;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                succeeded = status.success();
                break;
            }
            Ok(None) => {
                if started.elapsed() >= timeout {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
        }
    }
    let raw = reader.join().ok()?;
    if !succeeded {
        return None;
    }
    parse_grok_usage_json(&raw, Utc::now())
}

/// Non-interactive CLI quota refresh (`grok usage --json`) for an active `grok` account.
pub(crate) fn probe_grok_cli_usage_for_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<Option<ParsedUsage>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    if peer_cfg.cli != "grok" {
        return Ok(None);
    }
    let Some(acc) = peer_cfg.find_account(account_id) else {
        return Ok(None);
    };
    let Some(parsed) = probe_grok_cli_usage_json(peer_cfg, &acc, Duration::from_secs(15)) else {
        return Ok(None);
    };
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id {
        return Ok(None);
    }
    record_usage_snapshot_at(&tx, peer_id, account_id, &parsed, now_iso())?;
    let _ = log_event(
        &tx,
        "usage.probe",
        peer_id,
        &format!(
            "Usage CLI probe {}[{}]: weekly={}",
            peer_id,
            account_id,
            fmt_opt_pct(parsed.weekly_remaining_pct),
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "account_id": account_id,
            "weekly_remaining_pct": parsed.weekly_remaining_pct,
            "weekly_resets_at": parsed.weekly_resets_at,
            "source": "grok_usage_json",
        })),
    );
    tx.commit()?;
    let _ = set_meta(conn, &grok_check_key(peer_id), &now_iso());
    let _ = clear_pending_usage_refresh(conn, peer_id);
    Ok(Some(parsed))
}

/// Out-of-band CLI quota refresh for an active `grok` peer (zero keystrokes, works idle or busy).
pub fn probe_grok_active_cli_usage(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<Option<ParsedUsage>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    if peer_cfg.cli != "grok" {
        return Ok(None);
    }
    let pending = has_pending_usage_refresh(conn, peer_id);
    let now = Utc::now();
    let (cadence_secs, urgent) = active_usage_probe_cadence(ws, conn, peer_id, now);
    let cooldown = if urgent { cadence_secs } else { AGY_CHECK_SECS };
    if !pending && meta_time_within_at(conn, &grok_check_key(peer_id), cooldown, now) {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    probe_grok_cli_usage_for_account(ws, conn, peer_id, &account_id)
}

/// Operator-triggered zero-keystroke refresh for `grok` via `<exe> usage --json`.
pub fn try_refresh_grok_cli_budget(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<Option<BudgetRefreshOutcome>> {
    use BudgetRefreshOutcome::*;
    let Some(peer) = ws.config.peers.get(peer_id) else {
        return Ok(Some(UnknownPeer));
    };
    if peer.cli != "grok" {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    let Some(acc) = peer.find_account(&account_id) else {
        return Ok(None);
    };
    let cooldown_key = format!("budget.refresh.{peer_id}");
    if let Some(last) = get_meta(conn, &cooldown_key)
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
    {
        let remaining = 30 - (Utc::now() - last.with_timezone(&Utc)).num_seconds();
        if remaining > 0 {
            return Ok(Some(RateLimited {
                retry_after_secs: remaining.min(30),
            }));
        }
    }
    let epoch = begin_usage_probe(ws, peer_id, "manual", Some("Refreshing usage via CLI…"));
    let parsed = probe_grok_cli_usage_json(peer, &acc, Duration::from_secs(15));
    if is_usage_probe_cancelled(ws, peer_id, epoch) {
        return Ok(Some(ScreenChanged));
    }
    let Some(reading) = parsed else {
        clear_usage_probe_status(ws, peer_id);
        return Ok(Some(NoReading));
    };
    let read_at = now_iso();
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id {
        clear_usage_probe_status(ws, peer_id);
        return Ok(Some(NoReading));
    }
    record_usage_snapshot_at(&tx, peer_id, &account_id, &reading, read_at)?;
    let (observed_at, exhausted): (String, bool) = tx.query_row(
        "SELECT last_checked_at, exhausted FROM accounts WHERE peer_id=?1 AND account_id=?2",
        params![peer_id, account_id],
        |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)),
    )?;
    log_event(
        &tx,
        "usage.refresh",
        "operator",
        &format!("Refreshed usage for {peer_id}[{account_id}] (grok usage --json)"),
        None,
    )?;
    tx.commit()?;
    let _ = set_meta(
        conn,
        &cooldown_key,
        &Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
    );
    let _ = set_meta(conn, &grok_check_key(peer_id), &now_iso());
    let _ = clear_pending_usage_refresh(conn, peer_id);
    clear_usage_probe_status(ws, peer_id);
    Ok(Some(Refreshed {
        account_id,
        observed_at,
        reading,
        exhausted,
    }))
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
    if let Some((rem, reset)) = extract_claude_section(&text, "Current week (all models)", now)
        .or_else(|| extract_claude_section(&text, "Current week", now))
    {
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
    let tail = &text[idx + header.len()..];
    let lines: Vec<&str> = tail.lines().take(5).collect();
    let window = lines.join("\n");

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

/// A whole number, with or without commas in the right places. Not above 2^53, so that the page reads it exactly.
const WHOLE: &str = "([0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)";
fn whole_number(text: &str) -> Option<u64> {
    text.replace(',', "").parse().ok().filter(|n| *n <= 1 << 53)
}

fn agy_balance(amount: u64, source: &str, at: DateTime<Utc>) -> PaidReading {
    PaidReading::Balance { amount, unit: "AI Credits".into(), source: source.into(), observed_at: observed_iso(at) }
}

/// The balance in the "MODEL CREDITS" part of agy's checked usage screen. If it is there twice, it is not known.
fn agy_screen_credits(text: &str, at: DateTime<Utc>) -> Option<PaidReading> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(&format!("^Available AI Credits: {WHOLE}$")).unwrap());
    let rows = agy_group(text, "MODEL CREDITS")?;
    let mut found = rows.iter().filter_map(|row| re.captures(row));
    let amount = whole_number(&found.next()?[1])?;
    found.next().is_none().then(|| agy_balance(amount, "usage_cmd", at))
}

/// The balance in agy's own footer: the last row, directly below its empty prompt box, or below agy's "●" rows of
/// background work and their rule. Nothing is typed, and agy can be working. Text in chat or in a draft never counts,
/// and nor does a footer that is cut off or wrapped.
fn agy_footer_credits(screen: &str, at: DateTime<Utc>) -> Option<PaidReading> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(&format!(concat!(
        r"^(?:(?:\? for shortcuts|esc to cancel) +)?[A-Za-z0-9][A-Za-z0-9.-]*(?: [A-Za-z0-9][A-Za-z0-9.-]*)* · [A-Za-z]+",
        r"(?: · [0-9]+ (?:task\(s\)(?: · /tasks)?|subagent(?:\(s\)|s)?(?: · /agents)?))* · AI Credits: {}$"), WHOLE)).unwrap());
    let text = tmux::strip_ansi(screen);
    let mut rows = text.lines().rev().map(str::trim).skip_while(|row| row.is_empty());
    let amount = whole_number(&re.captures(rows.next()?)?[1])?;
    let rule = |row: &str| row.chars().count() >= 8 && row.chars().all(|c| c == '─');
    if !rule(rows.next()?) { return None; }
    let mut row = rows.next()?;
    let is_more = |s: &str| {
        s.strip_prefix("↓ ")
            .and_then(|r| r.strip_suffix(" more"))
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    };
    if is_more(row) {
        row = rows.next()?;
        if !row.starts_with('●') {
            return None;
        }
    }
    if row.starts_with('●') {
        while row.starts_with('●') { row = rows.next()?; }
        if !rule(row) { return None; }
        row = rows.next()?;
    }
    (row == ">" && rule(rows.next()?)).then(|| agy_balance(amount, "agy_footer", at))
}

/// Claude's "Usage credits" section, from a checked usage screen. The real layout, with made-up values:
///   Usage credits / ███░░░ 12% used / $6 / $50 spent · Resets Jan 1, 2027 (Asia/Taipei)
/// Narrow (<62 col) layout:
///   Usage credits · $6 / $50 spent · Resets Jan 1, 2027 (Asia/Taipei) / ███░░░ / 12% used
/// Only text below the screen's own tabs and its quota sections counts. Any other layout or currency is not known.
/// The section does not say which account it is for (see `save_paid`).
fn claude_spending(screen: &str, at: DateTime<Utc>) -> Option<PaidReading> {
    static RES: OnceLock<[Regex; 2]> = OnceLock::new();
    let [bar, amounts] = RES.get_or_init(|| {
        let usd = format!(r"\${WHOLE}(?:\.([0-9]{{1,2}}))?");
        [Regex::new(r"^[\x{2580}-\x{259F}━─. ]*[0-9]+% used$").unwrap(),
            Regex::new(&format!(r"^{usd}\s*/\s*{usd}\s+spent(?:\s+·\s+Resets\s+(.+))?$")).unwrap()]
    });
    let text = tmux::strip_ansi(screen);
    let rows: Vec<&str> = text.lines().map(str::trim).collect();
    let tabs = rows.iter().rposition(|row| claude_usage_tabs(row))?;
    let quota = tabs + 1 + rows[tabs + 1..].iter().position(|row| row.starts_with("Current week") || row.starts_with("Current session"))?;
    let heading = quota + rows[quota..].iter().position(|row| {
        *row == "Usage credits" || row.starts_with("Usage credits · ")
    })?;
    let c = if let Some(inline) = rows[heading].strip_prefix("Usage credits · ") {
        let mut section = rows[heading + 1..].iter().filter(|row| !row.is_empty());
        // Narrow layout puts the bar on the next line and `N% used` on the line after (or together).
        let next1 = section.next()?;
        if !bar.is_match(next1) {
            let next2 = section.next()?;
            if !bar.is_match(next2) { return None; }
        }
        amounts.captures(inline)?
    } else {
        let mut section = rows[heading + 1..].iter().filter(|row| !row.is_empty());
        if !bar.is_match(section.next()?) { return None; }
        amounts.captures(section.next()?)?
    };
    let usd = |whole: usize, cents: usize| {
        let cents: u64 = format!("{:0<2}", c.get(cents).map_or("", |m| m.as_str())).parse().ok()?;
        let total = whole_number(&c[whole])?.checked_mul(100)?.checked_add(cents)?;
        (total <= 1 << 53).then_some(total as f64 / 100.0)
    };
    let reset_at = c.get(5).and_then(|m| {
        let (date, zone) = m.as_str().strip_suffix(')')?.rsplit_once(" (")?;
        // A zone with summer time needs the offset on that date, so only fixed ones are read. Without one, no reset.
        if !matches!(zone, "Asia/Taipei" | "Asia/Shanghai" | "Asia/Singapore" | "Asia/Hong_Kong" | "UTC" | "GMT") { return None; }
        let offset = extract_tz_offset(zone)?;
        let midnight = NaiveDate::parse_from_str(date, "%b %e, %Y")
            .ok()
            .or_else(|| {
                // Claude omits the year when the reset date falls within the current calendar year (e.g. "Dec 1").
                let local_now = at.with_timezone(&offset);
                let with_year = format!("{date}, {}", local_now.year());
                let mut d = NaiveDate::parse_from_str(&with_year, "%b %e, %Y").ok()?;
                if d < local_now.date_naive() {
                    let next_year = format!("{date}, {}", local_now.year() + 1);
                    d = NaiveDate::parse_from_str(&next_year, "%b %e, %Y").ok()?;
                }
                Some(d)
            })?
            .and_hms_opt(0, 0, 0)?;
        let local = offset.from_local_datetime(&midnight).single()?;
        Some(local.with_timezone(&Utc).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    });
    Some(PaidReading::Spending {
        spent: usd(1, 2)?, limit: usd(3, 4)?, unit: "USD".into(), source: "usage_cmd".into(), observed_at: observed_iso(at), reset_at,
    })
}

fn claude_usage_tabs(row: &str) -> bool { row.contains("Settings") && row.contains("Status") && row.contains("Usage") }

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

    static WEEKLY_RE: OnceLock<Regex> = OnceLock::new();
    let weekly_re = WEEKLY_RE.get_or_init(|| {
        Regex::new(r"(?i)Weekly\s+limit:[^\n]*?(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)(?:(?:[^\n]*?|[ \t]*\r?\n[ \t]*)\(resets\s+([^)]+)\))?").unwrap()
    });
    if let Some(c) = weekly_re.captures(&text) {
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
        Regex::new(r"(?i)(?:5h|5-hour|five[- ]hour|session)\s+limit:[^\n]*?(\d+(?:\.\d+)?)\s*%\s*(left|remaining|used)(?:(?:[^\n]*?|[ \t]*\r?\n[ \t]*)\(resets\s+([^)]+)\))?").unwrap()
    });
    if let Some(c) = fiveh_re.captures(&text) {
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

/// Parse human reset strings from Claude (`Nov 28, 10am (Asia/Taipei)`, `Jan 2, 2027, 11pm (Asia/Taipei)`)
/// or Codex (`3:41 AM on 2 Dec`, `3:41 AM on 2 Jan 2027`).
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

    // Pattern A: Claude style "Nov 28, 10am (Asia/Taipei)", "Nov 28, 10:30pm",
    // or cross-year "Jan 2, 2027, 11pm (Asia/Taipei)" / "Jan 2, 2027 at 10am (Asia/Taipei)"
    static CLAUDE_DT_RE: OnceLock<Regex> = OnceLock::new();
    let claude_re = CLAUDE_DT_RE.get_or_init(|| {
        Regex::new(r"(?i)\b([A-Za-z]{3,9})\s+(\d{1,2})(?:,?\s+(\d{4}))?(?:\s*,\s*|\s+at\s+|\s*·\s*|\s+)(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b").unwrap()
    });
    if let Some(c) = claude_re.captures(trimmed) {
        let explicit_year = c.get(3).and_then(|m| m.as_str().parse::<i32>().ok());
        if let (Some(month), Ok(day), Ok(hr), Ok(min)) = (
            parse_month(&c[1]),
            c[2].parse::<u32>(),
            c[4].parse::<u32>(),
            c.get(5)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
        ) {
            let hr24 = to_24h(hr, &c[6]);
            return resolve_future_date_time(now_local, offset, explicit_year, month, day, hr24, min);
        }
    }

    // Pattern B1: Codex style "3:41 AM on 2 Dec" or "3:41 AM on 2 Jan 2027"
    static CODEX_DT_RE: OnceLock<Regex> = OnceLock::new();
    let codex_re = CODEX_DT_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(\d{1,2})(?::(\d{2}))?\s*(am|pm)\s+on\s+(\d{1,2})\s+([A-Za-z]{3,9})(?:,?\s+(\d{4}))?\b").unwrap()
    });
    if let Some(c) = codex_re.captures(trimmed) {
        let explicit_year = c.get(6).and_then(|m| m.as_str().parse::<i32>().ok());
        if let (Ok(hr), Ok(min), Ok(day), Some(month)) = (
            c[1].parse::<u32>(),
            c.get(2)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
            c[4].parse::<u32>(),
            parse_month(&c[5]),
        ) {
            let hr24 = to_24h(hr, &c[3]);
            return resolve_future_date_time(now_local, offset, explicit_year, month, day, hr24, min);
        }
    }

    // Pattern B2: Month-first "3:41 AM on Jan 2, 2027" or "3:41 AM on Jan 2"
    static CODEX_MD_RE: OnceLock<Regex> = OnceLock::new();
    let codex_md_re = CODEX_MD_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(\d{1,2})(?::(\d{2}))?\s*(am|pm)\s+on\s+([A-Za-z]{3,9})\s+(\d{1,2})(?:,?\s+(\d{4}))?\b").unwrap()
    });
    if let Some(c) = codex_md_re.captures(trimmed) {
        let explicit_year = c.get(6).and_then(|m| m.as_str().parse::<i32>().ok());
        if let (Ok(hr), Ok(min), Some(month), Ok(day)) = (
            c[1].parse::<u32>(),
            c.get(2)
                .map(|m| m.as_str().parse::<u32>())
                .unwrap_or(Ok(0)),
            parse_month(&c[4]),
            c[5].parse::<u32>(),
        ) {
            let hr24 = to_24h(hr, &c[3]);
            return resolve_future_date_time(now_local, offset, explicit_year, month, day, hr24, min);
        }
    }

    // Fail closed before Pattern C: if the reset string carries a calendar date cue (month,
    // weekday, 4-digit year, or `on <day>`) that Patterns A/B failed to parse, never silently
    // misclassify a multi-day future reset as "today/tomorrow".
    static DATE_CUE_RE: OnceLock<Regex> = OnceLock::new();
    let date_cue_re = DATE_CUE_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?|mon(?:day)?|tue(?:s(?:day)?)?|wed(?:nesday)?|thu(?:rs(?:day)?)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?|\d{4})\b|\bon\s+\d").unwrap()
    });
    if date_cue_re.is_match(trimmed) {
        return None;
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
    explicit_year: Option<i32>,
    month: u32,
    day: u32,
    hr24: u32,
    min: u32,
) -> Option<String> {
    let t = NaiveTime::from_hms_opt(hr24, min, 0)?;
    let dt = if let Some(year) = explicit_year {
        let date = NaiveDate::from_ymd_opt(year, month, day)?;
        offset.from_local_datetime(&date.and_time(t)).single()?
    } else {
        let candidate = |y: i32| {
            let date = NaiveDate::from_ymd_opt(y, month, day)?;
            offset.from_local_datetime(&date.and_time(t)).single()
        };
        let mut year = now_local.year();
        let mut dt = match candidate(year) {
            Some(dt) => dt,
            None => {
                // Handle Dec -> Feb 29 leap-year rollover when `year` is non-leap.
                year += 1;
                candidate(year)?
            }
        };
        // If more than 24h in the past, assume next year (Dec -> Jan wrap)
        if dt < now_local - ChronoDuration::hours(24) {
            year += 1;
            dt = candidate(year)?;
        }
        dt
    };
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
    let (active, exists, rows): (bool, bool, i64) = conn.query_row(
        "SELECT COALESCE(MAX(is_active = 1 AND account_id = ?2), 0),
                COALESCE(MAX(account_id = ?2), 0),
                COUNT(*)
         FROM accounts WHERE peer_id = ?1",
        params![peer_id, account_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    // The status bar doesn't say which account it is for, and it is read without the peer input lock.
    // A dedicated isolated `standby_probe` runs exclusively under the target standby account's credentials.
    let standby_proven = parsed.source == "standby_probe"
        && exists
        && parsed
            .account_label
            .as_deref()
            .map_or(true, |lbl| account_label_matches_account_id(lbl, account_id));
    let proven = (active && (parsed.source != "status_bar" || rows == 1)) || standby_proven;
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

/// One `schema_meta` row for each peer and account: its last credits reading, as JSON (`PaidReading`).
fn paid_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.paid.v1:{}", serde_json::json!([peer_id, account_id]))
}

/// A missing, damaged or older row, or one without a valid time or amount, is not a reading, and never 0.
fn saved_paid(conn: &Connection, peer_id: &str, account_id: &str) -> Option<PaidReading> {
    let saved: PaidReading = serde_json::from_str(&get_meta(conn, &paid_key(peer_id, account_id))?).ok()?;
    let amounts = match &saved { PaidReading::Balance { .. } => true, PaidReading::Spending { spent, limit, .. } => *spent >= 0.0 && *limit >= 0.0 };
    (amounts && saved.observed_at().is_some()).then_some(saved)
}

pub(crate) fn account_label_matches_account_id(label: &str, account_id: &str) -> bool {
    let label = label.trim();
    if label.eq_ignore_ascii_case(account_id) {
        return true;
    }
    if let Some((local, domain)) = label.split_once('@') {
        if local.eq_ignore_ascii_case(account_id) {
            return true;
        }
        if let Some(stem) = domain.split('.').next() {
            if stem.eq_ignore_ascii_case(account_id) {
                return true;
            }
        }
    }
    false
}

/// Whether these credits are this account's, checked in the same transaction as the save. It must be the only active
/// account. A footer never says whose it is, so it counts only for a peer with one account. If the screen names an
/// account, it must match: this account's ID, or with only one account, the name on its last reading.
/// Claude's screen names none. As for quota, its process was started on the active account, but `/login` in it could
/// change that, and nothing here would see it.
fn paid_is_this_accounts(conn: &Connection, peer_id: &str, account_id: &str, paid: &PaidReading, label: Option<&str>) -> Result<bool> {
    let from_standby = matches!(
        paid,
        PaidReading::Balance { source, .. } | PaidReading::Spending { source, .. } if source == "standby_probe"
    );
    if from_standby {
        let exists: bool = conn.query_row(
            "SELECT COUNT(*) > 0 FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| r.get(0),
        )?;
        let named = label.map_or(true, |l| account_label_matches_account_id(l, account_id));
        return Ok(exists && named);
    }
    let (active, rows, last_label): (bool, i64, Option<String>) = conn.query_row(
        "SELECT COALESCE(SUM(is_active), 0) = 1 AND COALESCE(MAX(is_active = 1 AND account_id = ?2), 0), COUNT(*),
                MAX(CASE WHEN account_id = ?2 THEN raw_note END)
         FROM accounts WHERE peer_id = ?1",
        params![peer_id, account_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let from_footer = matches!(paid, PaidReading::Balance { source, .. } if source == "agy_footer");
    let named = match label {
        None => true,
        Some(label) if rows == 1 => last_label.map_or(true, |last| last.eq_ignore_ascii_case(label)),
        Some(label) => account_label_matches_account_id(label, account_id),
    };
    Ok(active && named && (!from_footer || rows == 1 || label.is_some()))
}

/// The caller holds the write lock, and has checked the account. An older reading never replaces a newer one.
fn save_paid(conn: &Connection, peer_id: &str, account_id: &str, paid: &PaidReading) -> Result<()> {
    let saved_at = saved_paid(conn, peer_id, account_id).and_then(|saved| saved.observed_at());
    if saved_at > paid.observed_at() { return Ok(()); }
    set_meta(conn, &paid_key(peer_id, account_id), &serde_json::to_string(paid)?)
}

/// Saves only a credits reading (with optional account label verification) without touching quota values or times.
fn record_paid_reading(conn: &Connection, peer_id: &str, account_id: &str, paid: &PaidReading, label: Option<&str>) -> Result<bool> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let saved = if paid_is_this_accounts(&tx, peer_id, account_id, paid, label)? {
        save_paid(&tx, peer_id, account_id, paid)?;
        true
    } else {
        false
    };
    tx.commit()?;
    Ok(saved)
}

/// Saves only the footer's credits: no quota value, no quota time and no `last_checked_at`.
#[allow(dead_code)]
fn record_footer_credits(conn: &Connection, peer_id: &str, account_id: &str, paid: &PaidReading) -> Result<()> {
    let _ = record_paid_reading(conn, peer_id, account_id, paid, None)?;
    Ok(())
}

/// Verify via `/proc/<pane_pid>/environ` (`HOME/.gemini/antigravity-cli`) that the live `agy` pane
/// process is running on `account_id`'s uniquely configured profile directory.
fn verify_agy_pane_profile_owner(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> bool {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else { return false; };
    if peer_cfg.cli != "agy" { return false; }
    let Some(acc) = peer_cfg.find_account(account_id) else { return false; };
    let pane_pid: Option<i64> = conn
        .query_row("SELECT pane_pid FROM peers WHERE id = ?1", params![peer_id], |r| r.get(0))
        .optional()
        .ok()
        .flatten();
    let Some(pid) = pane_pid.filter(|&p| p > 0) else { return false; };
    let Ok(env_bytes) = std::fs::read(format!("/proc/{pid}/environ")) else { return false; };
    let proc_home = env_bytes
        .split(|&b| b == 0)
        .find_map(|entry| entry.strip_prefix(b"HOME="))
        .and_then(|v| std::str::from_utf8(v).ok())
        .filter(|s| !s.is_empty());
    let Some(proc_home) = proc_home else { return false; };
    let Ok(proc_prof) = std::fs::canonicalize(PathBuf::from(proc_home).join(".gemini/antigravity-cli")) else {
        return false;
    };
    let login_home = resolve_usage_home();
    let expected = agy_profile_dir_for_account(&login_home, Some(&acc));
    let Ok(expected_canon) = std::fs::canonicalize(&expected) else { return false; };
    if proc_prof != expected_canon {
        return false;
    }
    // Ensure no other configured account for this peer maps to the exact same canonical profile dir.
    !peer_cfg.accounts.iter().any(|other| {
        other.id != account_id
            && std::fs::canonicalize(agy_profile_dir_for_account(&login_home, Some(other)))
                .ok()
                .is_some_and(|p| p == expected_canon)
    })
}

/// Passive zero-keystroke scrape of agy's footer AI Credits during collector ticks.
/// Throttled to avoid redundant SQLite writes when the balance is unchanged within 60s.
pub fn sync_agy_footer_credits(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    screen: &str,
    captured_at: DateTime<Utc>,
) -> Result<bool> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else { return Ok(false); };
    if peer_cfg.cli != "agy" { return Ok(false); }
    let Some(paid) = agy_footer_credits(screen, captured_at) else { return Ok(false); };
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    if let Some(prev) = saved_paid(conn, peer_id, &account_id) {
        let same_amount = matches!(
            (&prev, &paid),
            (PaidReading::Balance { amount: a, .. }, PaidReading::Balance { amount: b, .. }) if a == b
        );
        if same_amount && prev.observed_at().is_some_and(|t| (captured_at - t).num_seconds() < 60) {
            return Ok(false);
        }
    }
    let verified_label = verify_agy_pane_profile_owner(ws, conn, peer_id, &account_id)
        .then_some(account_id.as_str());
    record_paid_reading(conn, peer_id, &account_id, &paid, verified_label)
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
    record_usage_snapshot_at(conn, peer_id, account_id, parsed, now_iso())
}

/// `now` is when the last check was made, for `last_checked_at`. Each value's own time is in `parsed`.
fn record_usage_snapshot_at(conn: &Connection, peer_id: &str, account_id: &str, parsed: &ParsedUsage, now: String) -> Result<()> {
    if conn.is_autocommit() {
        // Take the write lock before reading the old values, so that no other process can change them in between.
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        save_reading(&tx, peer_id, account_id, parsed, now)?;
        tx.commit()?;
        return Ok(());
    }
    conn.execute_batch("SAVEPOINT usage_reading")?;
    let saved = save_reading(conn, peer_id, account_id, parsed, now)
        .and_then(|()| Ok(conn.execute_batch("RELEASE SAVEPOINT usage_reading")?));
    if saved.is_err() {
        let _ = conn.execute_batch("ROLLBACK TO SAVEPOINT usage_reading; RELEASE SAVEPOINT usage_reading");
    }
    saved
}

/// The caller holds the transaction or savepoint. Anything that must be saved with a reading goes last.
fn save_reading(conn: &Connection, peer_id: &str, account_id: &str, parsed: &ParsedUsage, now: String) -> Result<()> {
    let times = reading_times(conn, peer_id, account_id, parsed)?;
    let paid = match &parsed.paid { // checked before the new name is saved below
        Some(paid) if paid_is_this_accounts(conn, peer_id, account_id, paid, parsed.account_label.as_deref())? => Some(paid),
        _ => None,
    };
    // Load previous state to preserve fields not present in a partial status-bar read
    let prev: Option<(Option<f64>, Option<f64>, Option<f64>, Option<String>)> = conn
        .query_row(
            "SELECT five_hour_remaining_pct, weekly_remaining_pct, credits_balance, five_hour_resets_at
             FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let (five_hour_before, weekly_before, credits_before, five_hour_resets_before) =
        prev.unwrap_or_default();

    let ref_dt = parsed.observed_at.unwrap_or_else(|| {
        DateTime::parse_from_rfc3339(&now)
            .ok()
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(Utc::now)
    });
    let five_hour_before_expired = five_hour_resets_before
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .is_some_and(|dt| dt.with_timezone(&Utc) <= ref_dt);

    let eff_weekly = parsed
        .weekly_remaining_pct
        .or(weekly_before);
    let eff_5h = parsed.five_hour_remaining_pct.or_else(|| {
        if five_hour_before_expired {
            None
        } else {
            five_hour_before
        }
    });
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

    // Credits are only for display, so if they can't be saved, the quota reading still is.
    if let Some(Err(err)) = paid.map(|paid| save_paid(conn, peer_id, account_id, paid)) {
        let _ = log_event(conn, "usage.credits_not_saved", peer_id, &format!("{peer_id}: its credits reading could not be saved: {err}"), None);
    }

    if parsed.weekly_remaining_pct.is_some() || parsed.five_hour_remaining_pct.is_some() {
        let _ = clear_standby_login_required_notice_tx(conn, peer_id, account_id, &now);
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
///
/// ```text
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
/// ```
///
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
        "claude" if usage_overlay("claude", current) && !usage_overlay("claude", before) =>
            parse_claude_usage(current, now).map(|r| ParsedUsage { paid: claude_spending(current, now), ..r }),
        "codex" => {
            if let Some(modal) = codex_session_status_modal(current) {
                if codex_session_status_modal(before).is_some() {
                    return None;
                }
                if modal.split_whitespace().collect::<Vec<_>>().join(" ").contains("limits may be stale") {
                    return None;
                }
                return parse_codex_usage(&modal, now).filter(|p| p.source == "usage_cmd");
            }
            // Legacy inline /status card (< v0.174.0): appears as a transcript block.
            // Never reparse an old block still visible while the new command is loading.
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

/// Codex v0.174.0+ interactive `/status` modal (`>_ Session status` ... `←/→ tabs ... esc close`).
/// Historical `› <user turn>` lines can remain visible above the modal in scrollback, so only rows
/// below the modal heading are checked for a restored prompt, spinner, or active work footer.
pub(crate) fn codex_session_status_modal(screen: &str) -> Option<String> {
    let text = tmux::strip_ansi(screen);
    if tmux::screen_has_approval_modal(&text) || tmux::feedback_question_shown(&text) {
        return None;
    }
    let lines: Vec<&str> = text.lines().map(str::trim_end).collect();
    let is_heading = |l: &str| {
        let t = l.trim_start();
        t.strip_prefix(">_ Session status")
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
    };
    let top = lines.iter().rposition(|l| is_heading(l))?;
    let is_keys = |l: &str| {
        let lower = l.trim().to_ascii_lowercase();
        lower.contains("tabs") && lower.ends_with("esc close")
    };
    let end = top + 1 + lines[top + 1..].iter().rposition(|l| is_keys(l))?;
    if !lines[top + 1..end].iter().any(|l| l.contains("Overview") && l.contains("Session")) {
        return None;
    }
    if lines[top + 1..].iter().any(|l| {
        let trimmed = l.trim_start();
        tmux::cli_prompt_line("codex", l)
            || trimmed.starts_with('✶')
            || starts_with_spinner(l)
            || l.to_ascii_lowercase().contains("esc to interrupt")
    }) {
        return None;
    }
    let trailing: Vec<&str> = lines[end + 1..].iter().copied().filter(|l| !l.trim().is_empty()).collect();
    if trailing.len() > 2
        || trailing.iter().any(|l| l.trim_start().to_ascii_lowercase().starts_with("gpt-"))
    {
        return None;
    }
    Some(lines[top..=end].join("\n"))
}

pub(crate) fn usage_overlay(cli: &str, screen: &str) -> bool {
    if cli == "codex" {
        return codex_session_status_modal(screen).is_some();
    }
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
        "claude" => screen.lines().any(claude_usage_tabs),
        _ => false,
    }
}


/// agy's open usage screen: its text, and the rows that tmux checks again
/// (from 1; 0 is no such row).
pub(crate) struct AgyUsageScreen {
    text: String,
    pub(crate) heading: usize,
    pub(crate) keys: usize,
    pub(crate) prompt: usize,
    /// Its status rows, below its keys, show any sign of work. Or a row above its heading starts with a spinner or agy's
    /// work text. Other text above can be quoted chat. Its own text can show a spinner while it loads.
    pub(crate) working: bool,
}

/// agy's usage screen, if it is clearly open. The real one, at 80x50:
///   ──────── / > / ──────── / └ Models & Quota / account, groups, credits /
///   ↑/↓ Scroll · pgup/pgdown Page · ctrl+end Bottom · ctrl+home Top · esc Close
///   then a status row, which sometimes shows neither of agy's footers
/// - The heading is directly below agy's prompt box, or is the top row. The box
///   must be empty. It can be partly off the top of the screen.
/// - The row of keys is below the heading. At most four rows follow it.
/// - There is no prompt below the heading. Below text quoted in chat, there
///   always is one, so that text never counts. Nor does a question.
/// - There is only one heading, one row of keys and at most one empty prompt.
/// The text is from the heading to the row of keys. Rows above it can move, and
/// the status row can change, without changing the reading. `working` says
/// whether the rows outside that text show work. Then Escape is never sent.
pub(crate) fn agy_usage_screen(screen: &str) -> Option<AgyUsageScreen> {
    static RES: OnceLock<[Regex; 4]> = OnceLock::new();
    let [heading, keys, empty, rule] = RES.get_or_init(|| [tmux::AGY_USAGE_HEADING, tmux::AGY_USAGE_KEYS, tmux::AGY_EMPTY_PROMPT, "^─{8,}$"]
        .map(|r| Regex::new(r).unwrap()));
    if tmux::screen_has_approval_modal(screen) || tmux::feedback_question_shown(screen) { return None; }
    let lines: Vec<&str> = screen.lines().map(str::trim_end).collect();
    let only = |r: &Regex| {
        let mut found = (0..lines.len()).filter(|&i| r.is_match(lines[i]));
        found.next().filter(|_| found.next().is_none())
    };
    let (top, end) = (only(heading)?, only(keys)?);
    if lines[top] != "└ Models & Quota" || end <= top { return None; }
    let above = |n: usize| top.checked_sub(n).map(|i| lines[i]);
    let is = |r: &Regex, line: Option<&str>| line.map_or(true, |l| r.is_match(l)); // a row above the top is not there
    if !is(rule, above(1)) || !is(empty, above(2)) || !is(rule, above(3)) { return None; }
    let prompts: Vec<usize> = (0..lines.len()).filter(|&i| empty.is_match(lines[i])).collect();
    if prompts != above(2).map(|_| top - 2).into_iter().collect::<Vec<_>>() { return None; }
    if lines[top + 1..].iter().any(|l| l.trim_start().starts_with(['>', '❯']))
        || lines[end + 1..].iter().filter(|l| !l.is_empty()).count() > 4 { return None; }
    let working = lines[..top].iter().any(|l| tmux::agy_status_row_shows_work(l) || starts_with_spinner(l))
        || lines[end + 1..].iter().any(|l| tmux::row_shows_work(l) || starts_with_spinner(l));
    Some(AgyUsageScreen { working, text: lines[top..=end].join("\n"), heading: top + 1, keys: end + 1, prompt: prompts.first().map_or(0, |p| p + 1) })
}

pub(crate) fn starts_with_spinner(row: &str) -> bool {
    let mut chars = row.trim_start().chars();
    matches!(chars.next(), Some(c) if ('⠁'..='⣿').contains(&c))
        && chars.next().is_none_or(char::is_whitespace)
}

/// agy's prompt box is back, with nothing from its usage screen below it. agy
/// can be idle, or can have started to work. Right after Escape, old text below
/// the box looks the same as an open screen, so that is not closed yet.
pub(crate) fn agy_usage_screen_closed(screen: &str) -> bool {
    let lines: Vec<&str> = screen.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
    let rule = |i: usize| lines.get(i).is_some_and(|l| l.len() >= 8 * '─'.len_utf8() && l.chars().all(|c| c == '─'));
    let Some(box_at) = (1..lines.len()).rev().find(|&i| lines[i].starts_with(['>', '❯']) && rule(i - 1) && rule(i + 1)) else { return false; };
    !tmux::screen_has_approval_modal(screen) && !tmux::feedback_question_shown(screen)
        && !lines[box_at + 1..].iter().any(|l| l.ends_with("Models & Quota") || l.ends_with("esc Close") || l.ends_with("Limit Remaining")
            || matches!(*l, "GEMINI MODELS" | "CLAUDE AND GPT MODELS" | "MODEL CREDITS"))
}

/// Never guess the group: without its own heading, no limit is Gemini's.
fn agy_screen_reading(text: &str, captured_at: DateTime<Utc>) -> Option<ParsedUsage> {
    let at = |name: &str| text.lines().position(|l| l == name);
    let gemini = at("GEMINI MODELS")?;
    if at("CLAUDE AND GPT MODELS").is_some_and(|other| other < gemini) { return None; }
    parse_agy_usage(text, captured_at).map(|r| ParsedUsage { paid: agy_screen_credits(text, captured_at), ..r })
}

enum UsageCommand {
    /// agy: a confirmed reading, when it was read, and whether its usage screen may still be open.
    AgyReading { reading: ParsedUsage, read_at: String, open: bool },
    Reading(ParsedUsage),
    NoTextSent,
    ScreenChanged,
    NoReading,
}

/// Types the usage command and reads the result. The caller holds the peer
/// input lock and has just checked the screen. `must_be_idle` is false only
/// for a forced check, whose prompt was never proven idle.
fn run_usage_command(
    ws: &Workspace, conn: &Connection, peer_id: &str, cli: &str, pane: &PaneProcess, cmd: &str, before: &str, must_be_idle: bool,
) -> Result<UsageCommand> {
    match tmux::send_usage_line_guarded(pane, peer_id, cli, cmd, before, must_be_idle)? {
        tmux::UsageLineOutcome::Sent => {}
        tmux::UsageLineOutcome::NoText => return Ok(UsageCommand::NoTextSent),
        tmux::UsageLineOutcome::Incomplete => return Ok(UsageCommand::ScreenChanged),
    }
    let mut result = if cli == "agy" { read_and_close_agy(pane) } else { read_and_close_usage(cli, pane, before, must_be_idle) };
    if cli == "agy" { // whatever the result: an Escape may have been sent
        let look_again = || { thread::sleep(Duration::from_secs(3)); tmux::capture_pane_for_pane(pane, 0).ok() };
        if let Some(sign) = tmux::capture_pane_for_pane(pane, 0).ok().and_then(|after| agy_interruption_sign(before, &after, look_again)) {
            report_agy_interruption(ws, conn, peer_id, sign);
        }
    }
    // agy may have started to work, so for agy this only asks whether its usage screen closed.
    let idle_again = || tmux::capture_pane_for_pane(pane, 0).is_ok_and(|s| if cli == "agy" { agy_usage_screen_closed(&s) } else { tmux::usage_read_screen(cli, &s).is_some() });
    let closed = matches!(result, Ok(UsageCommand::Reading(_) | UsageCommand::AgyReading { open: false, .. })) || idle_again();
    let kept = if let Ok(UsageCommand::AgyReading { open, .. }) = &mut result { *open = !closed; "has the new reading" } else { "kept the old reading" };
    if !closed {
        let message = format!("{peer_id}: after its usage command, its idle prompt did not come back. PeerSwarm pressed nothing more, {kept}, and will not check again until the prompt is back. Please look at its terminal. Wait until it shows no work. Then, only if its usage screen is still open, press Escape there once.");
        append_swarm_log(ws, "WARN", "usage-check", &message);
        let _ = log_event(conn, "usage.screen_not_restored", peer_id, &message, None);
    }
    result
}

/// How long agy gets to show a reading, and to show that its usage screen closed.
const AGY_READ_LIMIT: Duration = Duration::from_secs(7);
const AGY_CLOSE_LIMIT: Duration = Duration::from_secs(2);

/// agy: reads its usage screen, then closes it with at most one Escape. Escape
/// can cancel agy's work (TJ, item #141). So if work shows at any look once the
/// screen is open, or in tmux's own check, Escape is never sent, even if the
/// work stops. The screen stays open, and that is reported. Work that does not
/// show, or starts just before agy reads the key, is not seen.
/// Two looks at the screen's own text must match. If it clearly shows no
/// reading, it is still closed, but only after AGY_READ_LIMIT. On any other
/// screen nothing is pressed. tmux may refuse because the screen moved. Then
/// nothing was pressed, so look again. Once an Escape is sent, or may have been,
/// no more are. A confirmed reading is kept even if the screen stays open.
fn read_and_close_agy(pane: &PaneProcess) -> Result<UsageCommand> {
    let typed = std::time::Instant::now(); // Enter has been pressed
    let mut read: Option<(ParsedUsage, String)> = None;
    let done = |read: Option<(ParsedUsage, String)>, open: bool| match read {
        Some((reading, read_at)) => UsageCommand::AgyReading { reading, read_at, open },
        None => UsageCommand::NoReading,
    };
    let (mut last, mut seen, mut worked) = (None, false, false);
    while typed.elapsed() < AGY_READ_LIMIT + Duration::from_secs(1) {
        thread::sleep(Duration::from_millis(150));
        let captured_at = Utc::now(); // just before the capture, never after it
        // Another process or copy mode: not this check's screen any more.
        let Some(rows) = tmux::screen_rows_if_ready(pane)? else { return Ok(UsageCommand::ScreenChanged); };
        if tmux::screen_has_approval_modal(&rows) || tmux::feedback_question_shown(&rows) { return Ok(done(read, true)); }
        let Some(open) = agy_usage_screen(&rows) else {
            if seen && agy_usage_screen_closed(&rows) { return Ok(done(read, false)); } // someone closed it
            // Its edges are not clear, so a sign of work on any row counts.
            worked |= seen && rows.lines().any(|l| tmux::row_shows_work(l) || starts_with_spinner(l));
            last = None;
            continue;
        };
        seen = true;
        worked |= open.working;
        if last.as_ref() != Some(&open.text) { last = Some(open.text); continue; }
        if read.is_none() { read = agy_screen_reading(&open.text, captured_at).map(|r| (r, now_iso())); }
        if read.is_none() && typed.elapsed() < AGY_READ_LIMIT { continue; }
        if worked { return Ok(done(read, true)); } // never press Escape, now or later
        match tmux::close_agy_usage_screen(pane, open.heading, open.keys, open.prompt) {
            Ok(tmux::AgyEscape::Working) => return Ok(done(read, true)),
            Ok(tmux::AgyEscape::Moved) => { last = None; continue; }
            Ok(tmux::AgyEscape::Sent) | Err(_) => {}
        }
        let sent = std::time::Instant::now(); // or it may have been: never press again
        while sent.elapsed() < AGY_CLOSE_LIMIT {
            thread::sleep(Duration::from_millis(100));
            if matches!(tmux::screen_rows_if_ready(pane), Ok(Some(rows)) if agy_usage_screen_closed(&rows)) { return Ok(done(read, false)); }
        }
        return Ok(done(read, true));
    }
    Ok(done(read, true))
}

/// Claude and codex. Escape is pressed at most once, and only on the usage screen that this
/// command opened. On any other screen nothing is pressed. agy has `read_and_close_agy`.
fn read_and_close_usage(cli: &str, pane: &PaneProcess, before: &str, must_be_idle: bool) -> Result<UsageCommand> {
    let typed = std::time::Instant::now(); // Enter has been pressed
    let deadline = typed + Duration::from_secs(7);
    let step = Duration::from_millis(600);
    let mut last = None; // codex inline card: two looks in a row must give the same reading, by the same rule
    let mut last_codex_modal: Option<String> = None; // codex v0.174.0+ modal: two consecutive looks must match
    let mut codex_modal_opened = false;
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
                let Ok(screen) = tmux::capture_pane_for_pane(pane, 0) else {
                    return Ok(UsageCommand::ScreenChanged);
                };
                screen
            }
        };
        if tmux::screen_has_approval_modal(&current) { return Ok(UsageCommand::ScreenChanged); }
        let proven = new_usage_reading(cli, before, &current, captured_at);
        if cli == "codex" {
            if let Some(modal) = codex_session_status_modal(&current).filter(|_| codex_session_status_modal(before).is_none()) {
                codex_modal_opened = true;
                last = None;
                let Some(reading) = proven else {
                    last_codex_modal = None;
                    continue;
                };
                if last_codex_modal.as_deref() != Some(modal.as_str()) {
                    last_codex_modal = Some(modal);
                    continue;
                }
                let Ok(confirm) = tmux::capture_pane_for_pane(pane, 0) else {
                    return Ok(UsageCommand::ScreenChanged);
                };
                let Some(confirm_modal) = codex_session_status_modal(&confirm) else {
                    return Ok(UsageCommand::ScreenChanged);
                };
                if confirm_modal != modal {
                    last_codex_modal = Some(confirm_modal);
                    continue;
                }
                if !tmux::send_escape_to_usage_screen("codex", pane)? {
                    return Ok(UsageCommand::ScreenChanged);
                }
                for _ in 0..10 {
                    thread::sleep(Duration::from_millis(200));
                    match tmux::capture_pane_for_pane(pane, 0) {
                        Ok(screen) if tmux::usage_read_screen("codex", &screen).is_some() => {
                            return Ok(UsageCommand::Reading(reading));
                        }
                        Ok(_) => {}
                        Err(_) => return Ok(UsageCommand::ScreenChanged),
                    }
                }
                return Ok(if must_be_idle { UsageCommand::ScreenChanged } else { UsageCommand::Reading(reading) });
            }
            last_codex_modal = None;
            let look = proven.map(|r| (true, r))
                .or_else(|| if same_process { settled_codex_reading(before, &current, captured_at).map(|r| (false, r)) } else { None });
            match look {
                Some(look) if last.as_ref() == Some(&look) => return Ok(UsageCommand::Reading(look.1)),
                look => last = look,
            }
            continue;
        }
        let Some(reading) = proven else { continue; };
        // Claude's /usage panel renders stale cached percentages first with "Refreshing usage…"
        // while its live /api/oauth/usage fetch is in flight. Wait up to 5s for the live fetch
        // to complete so we capture fresh quota + Usage credits before pressing Escape.
        if cli == "claude"
            && typed.elapsed() < Duration::from_secs(5)
            && (current.contains("Refreshing usage") || current.contains("Loading usage data"))
        {
            continue;
        }
        let Ok(confirm) = tmux::capture_pane_for_pane(pane, 0) else { return Ok(UsageCommand::ScreenChanged); };
        if !usage_overlay(cli, &confirm) { return Ok(UsageCommand::ScreenChanged); }
        if confirm != current { continue; } // still drawing: read it again, with no key pressed
        if !tmux::send_escape_to_usage_screen(cli, pane)? { return Ok(UsageCommand::ScreenChanged); }
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(200));
            match tmux::capture_pane_for_pane(pane, 0) {
                Ok(screen) if tmux::usage_read_screen(cli, &screen).is_some() => {
                    return Ok(UsageCommand::Reading(reading));
                }
                Ok(_) => {}
                Err(_) => return Ok(UsageCommand::ScreenChanged),
            }
        }
        return Ok(if must_be_idle { UsageCommand::ScreenChanged } else { UsageCommand::Reading(reading) });
    }
    // If Codex v0.174.0+ opened the Session status modal without yielding a parseable reading
    // (e.g. "limits may be stale" or missing limits section), still close the modal with at most
    // one guarded Escape so Codex is never left frozen behind the overlay.
    if cli == "codex" && codex_modal_opened {
        if let Ok(screen) = tmux::capture_pane_for_pane(pane, 0) {
            if codex_session_status_modal(&screen).is_some()
                && !tmux::screen_has_approval_modal(&screen)
                && matches!(tmux::send_escape_to_usage_screen("codex", pane), Ok(true))
            {
                for _ in 0..10 {
                    thread::sleep(Duration::from_millis(200));
                    if tmux::capture_pane_for_pane(pane, 0)
                        .is_ok_and(|s| tmux::usage_read_screen("codex", &s).is_some())
                    {
                        break;
                    }
                }
            }
        }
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
    let Some(_input_guard) = tmux::try_peer_input_lock(ws, conn, peer_id)? else {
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

fn meta_time_within_at(conn: &Connection, key: &str, secs: i64, now: DateTime<Utc>) -> bool {
    get_meta(conn, key)
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .is_some_and(|at| (0..secs).contains(&(now - at.with_timezone(&Utc)).num_seconds()))
}

fn meta_time_within(conn: &Connection, key: &str, secs: i64) -> bool {
    meta_time_within_at(conn, key, secs, Utc::now())
}

/// How long Claude's screen must stay the same before a usage check types.
const CLAUDE_STILL: Duration = Duration::from_secs(3);

/// Claude's idle screen does not prove that it is idle. So look again at least
/// CLAUDE_STILL after `main`, the first look that passed. It must pass and match:
/// everything above the prompt whatever it says, the prompt and the footer. Only
/// recognized background-work text may change. Work that shows nothing, and
/// changes nothing in that time, is not seen. The other CLIs do not wait.
fn still_the_same_later(
    ws: &Workspace,
    peer_id: &str,
    cancel_epoch: u64,
    cli: &str,
    pane: &PaneProcess,
    main: &str,
) -> Result<bool> {
    if cli != "claude" {
        return Ok(!is_usage_probe_cancelled(ws, peer_id, cancel_epoch));
    }
    let deadline = std::time::Instant::now() + CLAUDE_STILL;
    while std::time::Instant::now() < deadline {
        if is_usage_probe_cancelled(ws, peer_id, cancel_epoch) {
            return Ok(false);
        }
        thread::sleep(Duration::from_millis(100));
    }
    if is_usage_probe_cancelled(ws, peer_id, cancel_epoch) {
        return Ok(false);
    }
    let Ok(screen) = tmux::capture_pane_for_pane(pane, 0) else { return Ok(false); };
    Ok(tmux::usage_read_screen(cli, &screen).as_deref() == Some(main))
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
    if peer_cfg.cli == "grok" {
        let account_id = crate::accounts::active_account_id(conn, peer_id)?;
        return probe_grok_cli_usage_for_account(ws, conn, peer_id, &account_id);
    }
    let health = tmux::probe_peer_health(ws, conn, peer_id)?;
    if !health.pane_alive {
        return Ok(None);
    }
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;

    // First try passive status-bar scrape (zero keystrokes)
    let Some((passive_pane, _)) = tmux::live_pane_for_workspace(ws, &health.tmux_target) else {
        return Ok(None);
    };
    if health.pane_pid != Some(passive_pane.pid) {
        return Ok(None);
    }
    let captured_at = Utc::now(); // just before the capture, never after it
    let Ok(initial_screen) = tmux::capture_pane_for_pane(&passive_pane, 0) else {
        return Ok(None);
    };
    if peer_cfg.cli == "agy" {
        if let Some(paid) = agy_footer_credits(&initial_screen, captured_at) {
            let verified_label = verify_agy_pane_profile_owner(ws, conn, peer_id, &account_id)
                .then_some(account_id.as_str());
            if let Err(err) = record_paid_reading(conn, peer_id, &account_id, &paid, verified_label) { // the quota check still runs
                append_swarm_log(ws, "WARN", "usage-check", &format!("{peer_id}: its credits reading could not be saved: {err}"));
            }
        }
    }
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

    let cmd = match peer_cfg.cli.as_str() {
        "codex" => "/status",
        "agy" | "claude" => "/usage",
        _ => return Ok(None),
    };

    // Copy mode, a dead pane or a different process: type nothing (a forced check too).
    // Resolve and compare against `health.pane_pid` BEFORE any Codex Alt+arrow navigation (#145 R4 I6).
    let Some(pane) = tmux::pane_ready_for_keys_for_workspace(ws, &health.tmux_target) else { return Ok(None); };
    if health.pane_pid != Some(pane.pid) { return Ok(None); }
    if peer_cfg.cli == "codex" && force && !tmux::ensure_codex_main_view_for_pane(&pane, &health.tmux_target, true) {
        return Ok(None);
    }
    let mut agy_attempt = None;
    if peer_cfg.cli == "agy" { // with or without a helper in sight: agy can hide its rows
        if !force && (meta_time_within(conn, &agy_check_key(peer_id), AGY_CHECK_SECS)
            || meta_time_within(conn, &agy_sign_key(peer_id), AGY_STOP_AFTER_SIGN_SECS)) {
            return Ok(None);
        }
        agy_attempt = Some(save_attempt_time(conn, agy_check_key(peer_id))?);
    }
    let cancel_epoch = usage_probe_cancel_epoch(ws, peer_id);
    let before = match &main {
        Some(main) if !force => {
            if !still_the_same_later(ws, peer_id, cancel_epoch, &peer_cfg.cli, &pane, main)? {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            }
            let Some(before) = last_look(&peer_cfg.cli, &pane, main)? else {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            };
            if is_usage_probe_cancelled(ws, peer_id, cancel_epoch) {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            }
            before
        }
        _ => { // forced: not proven idle, as before. But never type into agy's usage screen, or read one that was already open.
            let Ok(before) = tmux::capture_pane_for_pane(&pane, 0) else {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            };
            if (peer_cfg.cli == "agy" && tmux::agy_usage_screen_may_be_open(&before))
                || usage_overlay(&peer_cfg.cli, &before)
            {
                if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
                return Ok(None);
            }
            before
        }
    };
    let (parsed, read_at, open) = match run_usage_command(ws, conn, peer_id, &peer_cfg.cli, &pane, cmd, &before, !force)? {
        UsageCommand::Reading(reading) => (Some(reading), now_iso(), false),
        UsageCommand::AgyReading { reading, read_at, open } => (Some(reading), read_at, open),
        UsageCommand::NoTextSent => {
            if let Some(attempt) = &agy_attempt { undo_attempt_time(conn, attempt)?; }
            (None, now_iso(), false)
        }
        UsageCommand::ScreenChanged | UsageCommand::NoReading => (None, now_iso(), false),
    };
    if let Some(ref p) = parsed {
        if crate::accounts::active_account_id(conn, peer_id)? != account_id { return Ok(None); }
        record_usage_snapshot_at(conn, peer_id, &account_id, p, read_at)?;
        // Claude's /usage modal caps its scrollbox to 27 rows, so "Usage credits" can be clipped
        // below "What's contributing to your usage?". Backfill credits from ~/.claude.json cache.
        if peer_cfg.cli == "claude" && p.paid.is_none() {
            let _ = sync_claude_cached_usage(ws, conn, peer_id);
        }
        if open { return Ok(None); } // saved, but not a success: usage.screen_not_restored says why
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
    /// The reading was saved, but agy's usage screen may still be open.
    SavedScreenOpen { account_id: String, observed_at: String },
    UnknownPeer,
    Unsupported,
    Unavailable,
    Busy,
    AlreadyRunning,
    /// The operator has control of this terminal (item #161). It isn't queued.
    OperatorInControl,
    ScreenChanged,
    RateLimited { retry_after_secs: i64 },
    /// Standby account CLI credentials expired or logged out; operator must re-authenticate.
    LoginRequired { account_id: String },
    NoReading,
}

/// Operator-only, idle-gated live read, with a cross-process input lease and
/// a 30s minimum interval per peer between actual command attempts. No
/// provider model prompt is sent; only the CLI's local usage/status command.
pub fn refresh_peer_budget(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<BudgetRefreshOutcome> {
    use BudgetRefreshOutcome::*;
    let Some(peer) = ws.config.peers.get(peer_id) else { return Ok(UnknownPeer); };
    if peer.cli == "grok" {
        return Ok(try_refresh_grok_cli_budget(ws, conn, peer_id)?.unwrap_or(NoReading));
    }
    let cmd = match peer.cli.as_str() {
        "agy" | "claude" => "/usage",
        "codex" => "/status",
        _ => return Ok(Unsupported),
    };
    let _input_guard = match tmux::peer_input_lock_or_why(ws, conn, peer_id)? {
        Ok(guard) => guard,
        Err(tmux::OPERATOR_IN_CONTROL) => return Ok(OperatorInControl),
        Err(_) => return Ok(AlreadyRunning),
    };
    let health = tmux::probe_peer_health(ws, conn, peer_id)?;
    if !health.pane_alive { return Ok(Unavailable); }
    // Visible screen only: never treat old scrollback /usage as a new reading.
    let before = tmux::capture_pane_for_workspace(ws, &health.tmux_target, 0)?;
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
    let Some(pane) = tmux::pane_ready_for_keys_for_workspace(ws, &health.tmux_target) else { return Ok(Busy); };
    if health.pane_pid != Some(pane.pid) { return Ok(ScreenChanged); }
    let cancel_epoch = usage_probe_cancel_epoch(ws, peer_id);
    if !still_the_same_later(ws, peer_id, cancel_epoch, &peer.cli, &pane, &main)? { return Ok(ScreenChanged); }
    let mut attempts = vec![save_attempt_time(conn, cooldown_key)?];
    if peer.cli == "agy" { attempts.push(save_attempt_time(conn, agy_check_key(peer_id))?); }
    let Some(before) = last_look(&peer.cli, &pane, &main)? else {
        for attempt in &attempts { undo_attempt_time(conn, attempt)?; }
        return Ok(ScreenChanged);
    };
    if is_usage_probe_cancelled(ws, peer_id, cancel_epoch) {
        for attempt in &attempts { undo_attempt_time(conn, attempt)?; }
        return Ok(ScreenChanged);
    }
    let (reading, read_at, open) = match run_usage_command(ws, conn, peer_id, &peer.cli, &pane, cmd, &before, true)? {
        UsageCommand::Reading(reading) => (reading, now_iso(), false),
        UsageCommand::AgyReading { reading, read_at, open } => (reading, read_at, open),
        UsageCommand::NoTextSent => {
            for attempt in &attempts { undo_attempt_time(conn, attempt)?; }
            return Ok(ScreenChanged);
        }
        UsageCommand::ScreenChanged => return Ok(ScreenChanged),
        UsageCommand::NoReading => return Ok(NoReading),
    };
    // Take the write lock first. A transaction that reads before it writes does
    // not wait for another writer: it fails at once, and the reading is lost.
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    if crate::accounts::active_account_id(&tx, peer_id)? != account_id { return Ok(NoReading); }
    record_usage_snapshot_at(&tx, peer_id, &account_id, &reading, read_at)?;
    let (observed_at, exhausted): (String, bool) = tx.query_row(
        "SELECT last_checked_at, exhausted FROM accounts WHERE peer_id=?1 AND account_id=?2",
        params![peer_id, account_id], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)),
    )?;
    if open {
        tx.commit()?;
        return Ok(SavedScreenOpen { account_id, observed_at });
    }
    log_event(&tx, "usage.refresh", "operator", &format!("Refreshed usage for {peer_id}[{account_id}]"), None)?;
    tx.commit()?;
    let _ = clear_pending_usage_refresh(conn, peer_id);
    if peer.cli == "claude" && reading.paid.is_none() {
        let _ = sync_claude_cached_usage(ws, conn, peer_id);
    }
    Ok(Refreshed { account_id, observed_at, reading, exhausted })
}

const PENDING_REFRESH_TTL_SECS: i64 = 2 * 3600;
const AUTO_PROBE_SNOOZE_SECS: u64 = 10 * 60;
fn pending_refresh_key(peer_id: &str) -> String { format!("usage.pending_refresh.{peer_id}") }

#[derive(Debug, Default)]
struct LiveUsageProbeEntry {
    status: Option<UsageProbeStatus>,
    cancel_epoch: u64,
    auto_snooze_until: Option<std::time::Instant>,
    reset_retry_backoff: bool,
}

fn usage_probe_runtime() -> &'static std::sync::Mutex<std::collections::HashMap<(PathBuf, String), LiveUsageProbeEntry>> {
    static RT: OnceLock<std::sync::Mutex<std::collections::HashMap<(PathBuf, String), LiveUsageProbeEntry>>> = OnceLock::new();
    RT.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn probe_rt_key(ws: &Workspace, peer_id: &str) -> (PathBuf, String) {
    (ws.state_dir.clone(), peer_id.to_string())
}

pub fn usage_probe_cancel_epoch(ws: &Workspace, peer_id: &str) -> u64 {
    usage_probe_runtime()
        .lock()
        .ok()
        .and_then(|m| m.get(&probe_rt_key(ws, peer_id)).map(|e| e.cancel_epoch))
        .unwrap_or(0)
}

pub fn is_usage_probe_cancelled(ws: &Workspace, peer_id: &str, epoch: u64) -> bool {
    usage_probe_cancel_epoch(ws, peer_id) != epoch
}

pub fn begin_usage_probe(ws: &Workspace, peer_id: &str, source: &str, detail: Option<&str>) -> u64 {
    let mut map = usage_probe_runtime().lock().unwrap_or_else(|e| e.into_inner());
    let entry = map.entry(probe_rt_key(ws, peer_id)).or_default();
    if source == "manual" {
        entry.auto_snooze_until = None;
    }
    entry.status = Some(UsageProbeStatus {
        state: "probing".to_string(),
        source: source.to_string(),
        since: now_iso(),
        detail: detail.map(str::to_string),
    });
    entry.cancel_epoch
}

pub fn set_usage_probe_watching(ws: &Workspace, peer_id: &str, source: &str, detail: Option<&str>) -> bool {
    let mut map = usage_probe_runtime().lock().unwrap_or_else(|e| e.into_inner());
    let entry = map.entry(probe_rt_key(ws, peer_id)).or_default();
    let unchanged = entry.status.as_ref().is_some_and(|st| {
        st.state == "watching" && st.source == source && st.detail.as_deref() == detail
    });
    if unchanged {
        return false;
    }
    let since = entry
        .status
        .as_ref()
        .filter(|st| st.state == "watching")
        .map(|st| st.since.clone())
        .unwrap_or_else(now_iso);
    entry.status = Some(UsageProbeStatus {
        state: "watching".to_string(),
        source: source.to_string(),
        since,
        detail: detail.map(str::to_string),
    });
    true
}

pub fn clear_usage_probe_status(ws: &Workspace, peer_id: &str) -> bool {
    let mut map = usage_probe_runtime().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = map.get_mut(&probe_rt_key(ws, peer_id)) {
        return entry.status.take().is_some();
    }
    false
}

pub fn is_auto_usage_probe_snoozed(ws: &Workspace, peer_id: &str) -> bool {
    let Ok(mut map) = usage_probe_runtime().lock() else { return false; };
    if let Some(entry) = map.get_mut(&probe_rt_key(ws, peer_id)) {
        if let Some(until) = entry.auto_snooze_until {
            if std::time::Instant::now() < until {
                return true;
            }
            entry.auto_snooze_until = None;
        }
    }
    false
}

pub fn clear_auto_usage_probe_snooze(ws: &Workspace, peer_id: &str) {
    if let Ok(mut map) = usage_probe_runtime().lock() {
        if let Some(entry) = map.get_mut(&probe_rt_key(ws, peer_id)) {
            entry.auto_snooze_until = None;
        }
    }
}

pub fn take_usage_probe_retry_reset(ws: &Workspace, peer_id: &str) -> bool {
    if let Ok(mut map) = usage_probe_runtime().lock() {
        if let Some(entry) = map.get_mut(&probe_rt_key(ws, peer_id)) {
            if entry.reset_retry_backoff {
                entry.reset_retry_backoff = false;
                return true;
            }
        }
    }
    false
}

/// Queue a usage refresh for a peer that was busy when requested.
/// The collector's state-transition watcher keeps watching until the peer idles or is cancelled.
pub fn queue_pending_usage_refresh(conn: &Connection, peer_id: &str) -> Result<()> {
    set_meta(conn, &pending_refresh_key(peer_id), &now_iso())
}

pub fn has_pending_usage_refresh(conn: &Connection, peer_id: &str) -> bool {
    has_pending_usage_refresh_at(conn, peer_id, Utc::now())
}

fn has_pending_usage_refresh_at(conn: &Connection, peer_id: &str, now: DateTime<Utc>) -> bool {
    meta_time_within_at(conn, &pending_refresh_key(peer_id), PENDING_REFRESH_TTL_SECS, now)
}

pub fn clear_pending_usage_refresh(conn: &Connection, peer_id: &str) -> Result<()> {
    delete_meta(conn, &pending_refresh_key(peer_id))
}

/// Cancel any active or queued usage refresh/watch for `peer_id` and unstick retry/pause guards.
/// If an automatic watch was running or due, snoozes automatic probing briefly so the UI stops
/// swirling immediately until the operator taps Refresh again or the snooze expires.
pub fn cancel_usage_probe(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<bool> {
    let was_pending = has_pending_usage_refresh(conn, peer_id);
    let _ = clear_pending_usage_refresh(conn, peer_id);
    let _ = delete_meta(conn, &format!("budget.refresh.{peer_id}"));
    let _ = delete_meta(conn, &agy_sign_key(peer_id));
    let _ = delete_meta(conn, &agy_check_key(peer_id));

    let auto_due_now = peer_usage_probe_due(ws, conn, peer_id, Utc::now());
    let mut map = usage_probe_runtime().lock().unwrap_or_else(|e| e.into_inner());
    let entry = map.entry(probe_rt_key(ws, peer_id)).or_default();
    let had_live = entry.status.take().is_some();
    entry.cancel_epoch = entry.cancel_epoch.wrapping_add(1);
    entry.reset_retry_backoff = true;
    if auto_due_now {
        entry.auto_snooze_until =
            Some(std::time::Instant::now() + Duration::from_secs(AUTO_PROBE_SNOOZE_SECS));
    }
    Ok(had_live || was_pending)
}

pub fn current_usage_probe_status(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Option<UsageProbeStatus> {
    current_usage_probe_status_at(ws, conn, peer_id, Utc::now())
}

fn current_usage_probe_status_at(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> Option<UsageProbeStatus> {
    if let Ok(map) = usage_probe_runtime().lock() {
        if let Some(st) = map.get(&probe_rt_key(ws, peer_id)).and_then(|e| e.status.clone()) {
            return Some(st);
        }
    }
    if has_pending_usage_refresh_at(conn, peer_id, now) {
        let since = get_meta(conn, &pending_refresh_key(peer_id))
            .unwrap_or_else(|| now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        return Some(UsageProbeStatus {
            state: "watching".to_string(),
            source: "manual".to_string(),
            since,
            detail: Some("Waiting for idle prompt…".to_string()),
        });
    }
    None
}

/// Fast re-probe cadence when a peer's pane reports `quota_exhausted` while its saved numerical
/// reading has not yet confirmed `<= failover_below_pct`.
const QUOTA_EXHAUSTED_REPROBE_SECS: i64 = 120;
/// Tightened probe cadence while an active account is draining through its final 2% toward
/// `failover_below_pct` (~0.5%) so automatic failover fires promptly instead of waiting 30m.
const LOW_QUOTA_REPROBE_SECS: i64 = 300;
const LOW_QUOTA_REPROBE_BELOW_PCT: f64 = 2.0;

/// Compute `(effective_interval_secs, is_urgent_reprobe)` for `peer_id`'s active account.
/// - `quota_exhausted` pane without numerical confirmation (`eff_rem > failover_below_pct`) -> 2m.
/// - Active remaining in `(failover_below_pct, 2.0%]` -> 5m.
/// - Otherwise (including already-confirmed exhausted accounts with no standby) -> normal 30m.
fn active_usage_probe_cadence(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> (i64, bool) {
    let base_interval = usage_probe_interval_secs(ws) as i64;
    let failover_below = ws.config.budget.failover_below_pct;
    let peer_status: Option<String> = conn
        .query_row(
            "SELECT status FROM peers WHERE id = ?1",
            params![peer_id],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    let active_acc = crate::accounts::list_accounts(conn, Some(peer_id))
        .ok()
        .and_then(|accs| accs.into_iter().find(|a| a.is_active));
    let eff_rem = active_acc.as_ref().and_then(|a| effective_remaining(a, now));
    if peer_status.as_deref() == Some("quota_exhausted")
        && eff_rem.is_none_or(|r| r > failover_below)
    {
        return (base_interval.min(QUOTA_EXHAUSTED_REPROBE_SECS), true);
    }
    if eff_rem.is_some_and(|r| r > failover_below && r <= LOW_QUOTA_REPROBE_BELOW_PCT) {
        return (base_interval.min(LOW_QUOTA_REPROBE_SECS), true);
    }
    (base_interval, false)
}

/// Returns true if `peer_id` is due for an automatic usage probe:
/// - either an operator requested a refresh while the peer was busy (until fulfilled or cancelled), or
/// - its active account has no observed quota timestamp (or the latest observed quota is older
///   than the active probe cadence: 30m normal, 5m when `<= 2%` left, 2m on unconfirmed `quota_exhausted`).
/// Note: `agy`'s 24h tmux-interruption lock (`agy_sign_key`) gates ONLY interactive tmux `/usage`
/// inside `peer_ready_for_usage_probe` / `probe_peer_usage`, never blocking zero-keystroke
/// `agy usage --json`.
pub fn peer_usage_probe_due(ws: &Workspace, conn: &Connection, peer_id: &str, now: DateTime<Utc>) -> bool {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else { return false; };
    if !matches!(peer_cfg.cli.as_str(), "agy" | "claude" | "codex" | "grok") {
        return false;
    }
    let pending = has_pending_usage_refresh(conn, peer_id);
    let (interval, urgent) = active_usage_probe_cadence(ws, conn, peer_id, now);
    let agy_cooldown = if urgent { interval } else { AGY_CHECK_SECS };
    if peer_cfg.cli == "agy"
        && !pending
        && meta_time_within_at(conn, &agy_check_key(peer_id), agy_cooldown, now)
    {
        return false;
    }
    if peer_cfg.cli == "grok"
        && !pending
        && meta_time_within_at(conn, &grok_check_key(peer_id), agy_cooldown, now)
    {
        return false;
    }
    if pending {
        return true;
    }
    let Ok(account_id) = crate::accounts::active_account_id(conn, peer_id) else {
        return false;
    };
    let acc: Option<(Option<f64>, Option<f64>, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT weekly_remaining_pct, five_hour_remaining_pct, last_checked_at, source FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .ok()
        .flatten();
    let Some((weekly_val, five_hour_val, last_checked_at, source)) = acc else {
        return true;
    };
    let latest_observed = [
        observed_time(conn, &observed_key(peer_id, &account_id, "weekly"), weekly_val),
        observed_time(conn, &observed_key(peer_id, &account_id, "five_hour"), five_hour_val),
    ]
    .into_iter()
    .flatten()
    .max();
    if let Some(observed_at) = latest_observed {
        return (now - observed_at).num_seconds() >= interval;
    }
    // Codex's `/status` and `jsonl` rate-limit sources intentionally do not record a screen
    // `observed_at` timestamp (see `parse_codex_usage`). Fall back to `last_checked_at` for real
    // Codex telemetry sources so a fresh `jsonl` update or successful `/status` probe does not
    // immediately re-trigger `/status` on every collector tick.
    if peer_cfg.cli == "codex"
        && (weekly_val.is_some() || five_hour_val.is_some())
        && matches!(source.as_deref(), Some("usage_cmd" | "jsonl" | "status_bar"))
    {
        if let Some(checked_at) = last_checked_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc))
        {
            return (now - checked_at).num_seconds() >= interval;
        }
    }
    // No dated observation yet (e.g. "age not known"): due immediately on first idle prompt.
    true
}

/// Fast read-only readiness check (zero keystrokes, zero sleeps) used by the transition-driven
/// collector watcher to decide whether an overdue peer is currently sitting at a provably idle
/// empty prompt and can be probed right now.
pub fn peer_ready_for_usage_probe(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<bool> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else { return Ok(false); };
    if !matches!(peer_cfg.cli.as_str(), "agy" | "claude" | "codex") {
        return Ok(false);
    }
    if peer_cfg.cli == "agy"
        && (meta_time_within(conn, &agy_check_key(peer_id), AGY_CHECK_SECS)
            || meta_time_within(conn, &agy_sign_key(peer_id), AGY_STOP_AFTER_SIGN_SECS))
    {
        return Ok(false);
    }
    let health = tmux::probe_peer_health(ws, conn, peer_id)?;
    if !health.pane_alive {
        return Ok(false);
    }
    let screen = tmux::capture_pane_for_workspace(ws, &health.tmux_target, 0).unwrap_or_default();
    if peer_cfg.cli == "codex" && tmux::is_codex_subagent_view(&screen) {
        return Ok(false);
    }
    Ok(usage_read_status_ok(&peer_cfg.cli, &health.status, &screen)
        && tmux::usage_read_screen(&peer_cfg.cli, &screen).is_some())
}

fn expand_tilde_path(raw: &str, home: &Path) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        home.join(rest)
    } else if raw == "~" {
        home.to_path_buf()
    } else {
        PathBuf::from(raw)
    }
}

/// Pure parser for Claude Code's `.claude.json` `cachedUsageUtilization` entry.
/// Requires:
/// - `projects` contains an entry matching this workspace (prevents leaking host `~/.claude.json`
///   into isolated temporary test workspaces),
/// - `cachedUsageUtilization.accountUuid` matches `oauthAccount.accountUuid`,
/// - `oauthAccount.emailAddress` attributes cleanly to `account_id` (required when multi-account),
/// - `fetchedAtMs` is valid and within [-5m, +24h] of `now`.
fn parse_claude_cached_usage_json(
    raw: &str,
    account_id: &str,
    single_account: bool,
    workspace_roots: &[String],
    now: DateTime<Utc>,
) -> Option<ParsedUsage> {
    let v: serde_json::Value = serde_json::from_str(raw).ok()?;
    let projects = v.get("projects")?.as_object()?;
    let matches_ws = workspace_roots.iter().any(|root| {
        !root.is_empty()
            && projects.keys().any(|k| {
                k == root
                    || k.starts_with(&format!("{root}/"))
                    || root.starts_with(&format!("{k}/"))
            })
    });
    if !matches_ws {
        return None;
    }

    let oa = v.get("oauthAccount")?.as_object()?;
    let oa_uuid = oa.get("accountUuid")?.as_str().map(str::trim).filter(|s| !s.is_empty())?;
    let email = oa.get("emailAddress")?.as_str().map(str::trim).filter(|s| !s.is_empty())?;
    if !single_account && !account_label_matches_account_id(email, account_id) {
        return None;
    }

    let cu = v.get("cachedUsageUtilization")?.as_object()?;
    let cu_uuid = cu.get("accountUuid")?.as_str().map(str::trim).filter(|s| !s.is_empty())?;
    if cu_uuid != oa_uuid {
        return None;
    }
    let fetched_ms = cu.get("fetchedAtMs")?.as_i64()?;
    let fetched_at = DateTime::<Utc>::from_timestamp_millis(fetched_ms)?;
    let age_secs = (now - fetched_at).num_seconds();
    if age_secs < -300 || age_secs > 24 * 3600 {
        return None;
    }

    let util = cu.get("utilization")?.as_object()?;
    let norm_reset = |s: &str| -> Option<String> {
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.with_timezone(&Utc).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    };

    let mut out = ParsedUsage {
        source: "claude_cache".to_string(),
        account_label: Some(email.to_string()),
        observed_at: Some(fetched_at),
        ..Default::default()
    };

    if let Some(seven) = util.get("seven_day").and_then(|x| x.as_object()) {
        if let Some(used) = seven.get("utilization").and_then(|x| x.as_f64()).filter(|u| u.is_finite() && (0.0..=100.0).contains(u)) {
            out.weekly_remaining_pct = Some((100.0 - used).clamp(0.0, 100.0));
            out.weekly_resets_at = seven.get("resets_at").and_then(|x| x.as_str()).and_then(norm_reset);
        }
    }
    if let Some(five) = util.get("five_hour").and_then(|x| x.as_object()) {
        if let Some(used) = five.get("utilization").and_then(|x| x.as_f64()).filter(|u| u.is_finite() && (0.0..=100.0).contains(u)) {
            out.five_hour_remaining_pct = Some((100.0 - used).clamp(0.0, 100.0));
            out.five_hour_resets_at = five.get("resets_at").and_then(|x| x.as_str()).and_then(norm_reset);
        }
    }
    if let Some(limits) = util.get("limits").and_then(|x| x.as_array()) {
        for lim in limits {
            let kind = lim.get("kind").and_then(|x| x.as_str()).unwrap_or("");
            let pct = lim.get("percent").and_then(|x| x.as_f64()).filter(|u| u.is_finite() && (0.0..=100.0).contains(u));
            let Some(pct) = pct else { continue; };
            if kind == "weekly_all" && out.weekly_remaining_pct.is_none() {
                out.weekly_remaining_pct = Some((100.0 - pct).clamp(0.0, 100.0));
                out.weekly_resets_at = lim.get("resets_at").and_then(|x| x.as_str()).and_then(norm_reset);
            } else if kind == "weekly_scoped" && out.secondary_pool_remaining_pct.is_none() {
                let model = lim
                    .get("scope")
                    .and_then(|s| s.get("model"))
                    .and_then(|m| m.get("display_name"))
                    .and_then(|d| d.as_str())
                    .unwrap_or("");
                if matches!(model.to_ascii_lowercase().as_str(), "fable" | "opus" | "sonnet") {
                    out.secondary_pool_remaining_pct = Some((100.0 - pct).clamp(0.0, 100.0));
                }
            }
        }
    }

    // Extract paid usage credits from `extra_usage` (primary) or `spend` (fallback).
    let paid_from_extra = util.get("extra_usage").and_then(|x| x.as_object()).and_then(|eu| {
        if !eu.get("is_enabled").and_then(|b| b.as_bool()).unwrap_or(false) {
            return None;
        }
        let currency = eu.get("currency").and_then(|s| s.as_str()).unwrap_or("USD");
        if !currency.eq_ignore_ascii_case("USD") {
            return None;
        }
        let used = eu.get("used_credits")?.as_f64().filter(|v| v.is_finite() && *v >= 0.0)?;
        let limit = eu.get("monthly_limit")?.as_f64().filter(|v| v.is_finite() && *v > 0.0)?;
        let exp = eu.get("decimal_places").and_then(|d| d.as_i64()).unwrap_or(2).clamp(0, 6) as i32;
        let scale = 10f64.powi(exp);
        Some(PaidReading::Spending {
            spent: (used / scale * 100.0).round() / 100.0,
            limit: (limit / scale * 100.0).round() / 100.0,
            unit: "USD".into(),
            source: "claude_cache".into(),
            observed_at: observed_iso(fetched_at),
            reset_at: None,
        })
    });
    let paid_from_spend = util.get("spend").and_then(|x| x.as_object()).and_then(|sp| {
        if !sp.get("enabled").and_then(|b| b.as_bool()).unwrap_or(false) {
            return None;
        }
        let u = sp.get("used")?.as_object()?;
        let l = sp.get("limit")?.as_object()?;
        if !u.get("currency").and_then(|s| s.as_str()).unwrap_or("").eq_ignore_ascii_case("USD")
            || !l.get("currency").and_then(|s| s.as_str()).unwrap_or("").eq_ignore_ascii_case("USD")
        {
            return None;
        }
        let used_minor = u.get("amount_minor")?.as_f64().filter(|v| v.is_finite() && *v >= 0.0)?;
        let limit_minor = l.get("amount_minor")?.as_f64().filter(|v| v.is_finite() && *v > 0.0)?;
        let u_exp = u.get("exponent").and_then(|d| d.as_i64()).unwrap_or(2).clamp(0, 6) as i32;
        let l_exp = l.get("exponent").and_then(|d| d.as_i64()).unwrap_or(2).clamp(0, 6) as i32;
        Some(PaidReading::Spending {
            spent: (used_minor / 10f64.powi(u_exp) * 100.0).round() / 100.0,
            limit: (limit_minor / 10f64.powi(l_exp) * 100.0).round() / 100.0,
            unit: "USD".into(),
            source: "claude_cache".into(),
            observed_at: observed_iso(fetched_at),
            reset_at: None,
        })
    });
    out.paid = paid_from_extra.or(paid_from_spend);

    if out.weekly_remaining_pct.is_none() && out.five_hour_remaining_pct.is_none() && out.paid.is_none() {
        return None;
    }
    out.exhausted = out.weekly_remaining_pct.map(|p| p <= 0.5).unwrap_or(false)
        || out.five_hour_remaining_pct.map(|p| p <= 0.5).unwrap_or(false);
    Some(out)
}

/// Passive zero-keystroke sync from Claude Code's local `.claude.json` `cachedUsageUtilization`.
/// Only persists strictly newer quota and/or credits for the verified active Claude account, so
/// Claude's 27-row `/usage` scrollbox clipping never loses Usage credits and background Claude
/// fetches refresh both quota and credits without typing a single keystroke.
pub fn sync_claude_cached_usage(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<bool> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else { return Ok(false); };
    if peer_cfg.cli != "claude" {
        return Ok(false);
    }
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let account_id = crate::accounts::active_account_id(conn, peer_id)?;
    let config_path = peer_cfg
        .accounts
        .iter()
        .find(|a| a.id == account_id)
        .and_then(|a| a.env.get("CLAUDE_CONFIG_DIR"))
        .map(|dir| expand_tilde_path(dir, &home).join(".claude.json"))
        .unwrap_or_else(|| home.join(".claude.json"));
    let Ok(raw) = std::fs::read_to_string(&config_path) else {
        return Ok(false);
    };
    let rows: i64 = conn.query_row(
        "SELECT COUNT(*) FROM accounts WHERE peer_id = ?1",
        params![peer_id],
        |r| r.get(0),
    )?;
    let mut workspace_roots = vec![
        ws.repo_root.display().to_string(),
        ws.peers_dir.join(peer_id).display().to_string(),
    ];
    if let Ok(canon) = std::fs::canonicalize(&ws.repo_root) {
        let s = canon.display().to_string();
        if !workspace_roots.contains(&s) {
            workspace_roots.push(s);
        }
    }
    let Some(parsed) = parse_claude_cached_usage_json(
        &raw,
        &account_id,
        rows == 1,
        &workspace_roots,
        Utc::now(),
    ) else {
        return Ok(false);
    };
    let Some(fetched_at) = parsed.observed_at else {
        return Ok(false);
    };

    let current_vals: Option<(Option<f64>, Option<f64>)> = conn
        .query_row(
            "SELECT weekly_remaining_pct, five_hour_remaining_pct FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (cur_w, cur_5h) = current_vals.unwrap_or_default();
    let saved_quota_at = [
        observed_time(conn, &observed_key(peer_id, &account_id, "weekly"), cur_w),
        observed_time(conn, &observed_key(peer_id, &account_id, "five_hour"), cur_5h),
    ]
    .into_iter()
    .flatten()
    .max();
    let saved_paid_at = saved_paid(conn, peer_id, &account_id).and_then(|p| p.observed_at());

    let mut updated = false;
    let has_quota = parsed.weekly_remaining_pct.is_some() || parsed.five_hour_remaining_pct.is_some();
    if has_quota && saved_quota_at.is_none_or(|t| fetched_at > t) {
        if crate::accounts::active_account_id(conn, peer_id)? == account_id {
            record_usage_snapshot_at(conn, peer_id, &account_id, &parsed, observed_iso(fetched_at))?;
            updated = true;
        }
    } else if let Some(ref paid) = parsed.paid {
        if saved_paid_at.is_none_or(|t| fetched_at > t) {
            if record_paid_reading(conn, peer_id, &account_id, paid, parsed.account_label.as_deref())? {
                updated = true;
            }
        }
    }
    Ok(updated)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandbyProbeOutcome {
    pub peer_id: String,
    pub account_id: String,
    pub probed: bool,
    pub skipped: bool,
    pub weekly_remaining_pct: Option<f64>,
    pub five_hour_remaining_pct: Option<f64>,
    pub weekly_resets_at: Option<String>,
    pub paid_captured: bool,
    #[serde(default)]
    pub primed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prime_reason: Option<String>,
    pub note: String,
}

fn standby_probe_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.standby_probe_at.{peer_id}.{account_id}")
}

fn standby_attempt_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.standby_attempt_at.{peer_id}.{account_id}")
}

fn standby_primed_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.standby_primed.{peer_id}.{account_id}")
}

fn standby_prime_attempt_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.standby_prime_attempt_at.{peer_id}.{account_id}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StandbyPrimeReason {
    /// Standby weekly quota jumped from <95% to ~100% or previous weekly reset rolled over.
    ResetDetected,
    /// Standby is at ~100% weekly with no reset timestamp (e.g. null / epoch-0).
    MissingResetTimer,
    /// Standby is at ~100% weekly with a floating (`~observed + 7d`) or forward-sliding reset timestamp.
    FloatingResetTimer,
}

impl StandbyPrimeReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::ResetDetected => "reset_detected",
            Self::MissingResetTimer => "missing_reset_timer",
            Self::FloatingResetTimer => "floating_reset_timer",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StandbyPrimeRecord {
    primed_at: String,
    #[serde(default)]
    resets_at: Option<String>,
}

fn load_standby_prime_record(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Option<StandbyPrimeRecord> {
    let raw = get_meta(conn, &standby_primed_key(peer_id, account_id))?;
    serde_json::from_str::<StandbyPrimeRecord>(&raw).ok()
}

fn save_standby_prime_record(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    primed_at: DateTime<Utc>,
    resets_at: Option<&str>,
) -> Result<()> {
    let rec = StandbyPrimeRecord {
        primed_at: primed_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        resets_at: resets_at.map(str::to_string),
    };
    set_meta(
        conn,
        &standby_primed_key(peer_id, account_id),
        &serde_json::to_string(&rec)?,
    )
}

#[allow(clippy::too_many_arguments)]
fn standby_needs_reset_prime(
    prev_weekly_pct: Option<f64>,
    prev_weekly_resets_at: Option<DateTime<Utc>>,
    new_weekly_pct: Option<f64>,
    new_five_hour_pct: Option<f64>,
    new_weekly_resets_at: Option<DateTime<Utc>>,
    last_primed: Option<&StandbyPrimeRecord>,
    last_prime_attempt: Option<DateTime<Utc>>,
    observed_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<StandbyPrimeReason> {
    // Only prime standby accounts sitting at ~100% weekly capacity.
    if !new_weekly_pct.is_some_and(|w| w >= 99.9) {
        return None;
    }
    // Never hammer a failing/logged-out CLI: enforce a 60m attempt backoff.
    if last_prime_attempt.is_some_and(|att| (0..3600).contains(&(now - att).num_seconds())) {
        return None;
    }

    let prev_reset_expired = prev_weekly_resets_at.is_some_and(|dt| dt <= now);
    let jumped_from_used = prev_weekly_pct.is_some_and(|w| w < 95.0);
    let reset_detected = prev_reset_expired || jumped_from_used;

    let missing_timer = new_weekly_resets_at.is_none();
    let seven_days_secs: i64 = 7 * 86_400;
    let floating_at_7d = new_weekly_resets_at
        .is_some_and(|dt| ((dt - observed_at).num_seconds() - seven_days_secs).abs() <= 900);
    let slid_forward = match (prev_weekly_pct, prev_weekly_resets_at, new_weekly_resets_at) {
        (Some(pw), Some(pr), Some(nr)) if pw >= 99.9 && (nr - pr).num_seconds() >= 600 => true,
        _ => false,
    };
    let floating_timer = floating_at_7d || slid_forward;

    // If the 5-hour window already dropped below ~100% and a concrete non-sliding weekly
    // reset timestamp is present, a real request has already started the clock.
    let already_used_5h = new_five_hour_pct.is_some_and(|h| h < 99.9);
    if already_used_5h && !missing_timer && !slid_forward {
        return None;
    }

    if let Some(primed) = last_primed {
        if let Ok(primed_at) = DateTime::parse_from_rfc3339(&primed.primed_at) {
            let primed_at = primed_at.with_timezone(&Utc);
            let since_primed = (now - primed_at).num_seconds();
            if (0..3600).contains(&since_primed) {
                return None;
            }
            let primed_reset_still_future = primed
                .resets_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc) > now)
                .unwrap_or(true);
            let same_cycle = since_primed < 6 * 86_400 && !reset_detected && primed_reset_still_future;
            if same_cycle {
                if slid_forward && since_primed >= 12 * 3600 {
                    return Some(StandbyPrimeReason::FloatingResetTimer);
                }
                return None;
            }
        }
    }

    if reset_detected {
        Some(StandbyPrimeReason::ResetDetected)
    } else if missing_timer {
        Some(StandbyPrimeReason::MissingResetTimer)
    } else if floating_timer {
        Some(StandbyPrimeReason::FloatingResetTimer)
    } else {
        None
    }
}

fn standby_prime_model_for_agy(peer_cfg: &crate::config::PeerConfig) -> String {
    let raw = peer_cfg
        .tiers
        .fast
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let m = peer_cfg.model.trim();
            (!m.is_empty()).then_some(m)
        })
        .unwrap_or("gemini-4-hydrogen-low");
    if !raw.starts_with("gemini-") {
        return "gemini-4-hydrogen-low".to_string();
    }
    for suffix in ["-xhigh", "-high", "-medium", "-max"] {
        if let Some(stem) = raw.strip_suffix(suffix) {
            return format!("{stem}-low");
        }
    }
    if raw.ends_with("-low") {
        raw.to_string()
    } else {
        format!("{raw}-low")
    }
}

fn build_standby_prime_args(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
) -> Result<(String, Vec<String>)> {
    let exe = acc
        .executable
        .as_deref()
        .or(peer_cfg.executable.as_deref())
        .unwrap_or(peer_cfg.cli.as_str())
        .to_string();
    let args: Vec<String> = match peer_cfg.cli.as_str() {
        "agy" => {
            let model = standby_prime_model_for_agy(peer_cfg);
            let mut v = vec![
                "--disable-slash-commands".to_string(),
                "--print-timeout".to_string(),
                "45s".to_string(),
                "--model".to_string(),
                model,
            ];
            v.extend(acc.extra_args.clone());
            v.push("--print".to_string());
            v.push("Reply with ok".to_string());
            v
        }
        "claude" => {
            let model = peer_cfg
                .tiers
                .fast
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("sonnet")
                .to_string();
            let mut v = vec![
                "--no-session-persistence".to_string(),
                "--tools".to_string(),
                String::new(),
                "--strict-mcp-config".to_string(),
                "--model".to_string(),
                model,
                "--effort".to_string(),
                "low".to_string(),
                "--system-prompt".to_string(),
                "Reply with ok".to_string(),
                "--dangerously-skip-permissions".to_string(),
            ];
            v.extend(acc.extra_args.clone());
            v.push("-p".to_string());
            v.push("ok".to_string());
            v
        }
        "codex" => {
            let model = peer_cfg
                .tiers
                .fast
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    let m = peer_cfg.model.trim();
                    (!m.is_empty()).then_some(m)
                });
            let mut v = vec![
                "exec".to_string(),
                "--ephemeral".to_string(),
                "--skip-git-repo-check".to_string(),
                "--sandbox".to_string(),
                "read-only".to_string(),
                "-c".to_string(),
                "model_reasoning_effort=\"low\"".to_string(),
            ];
            if let Some(m) = model {
                v.push("-m".to_string());
                v.push(m.to_string());
            }
            v.extend(acc.extra_args.clone());
            v.push("Reply with ok".to_string());
            v
        }
        "grok" => {
            let raw_model = peer_cfg
                .tiers
                .fast
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    let m = peer_cfg.model.trim();
                    (!m.is_empty()).then_some(m)
                })
                .unwrap_or("gemini-helium");
            let model = raw_model
                .split_once(' ')
                .map(|(head, _)| head.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(raw_model);
            let mut v = vec![
                "-p".to_string(),
                "Reply with ok".to_string(),
                "--max-turns".to_string(),
                "1".to_string(),
                "--no-subagents".to_string(),
                "--no-memory".to_string(),
                "--always-approve".to_string(),
                "-m".to_string(),
                model.to_string(),
                "--reasoning-effort".to_string(),
                "low".to_string(),
            ];
            v.extend(acc.extra_args.clone());
            v
        }
        other => anyhow::bail!("standby reset primer unsupported for cli '{other}'"),
    };
    Ok((exe, args))
}

enum StandbyPrimeExec {
    Succeeded,
    SkippedTestIsolation,
}

struct StandbyPrimeDirGuard(PathBuf);

impl Drop for StandbyPrimeDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Sends one minimal headless dummy prompt via the standby account's isolated CLI/credentials so
/// the vendor starts that account's next weekly/5h reset timer immediately after reset.
fn run_standby_prime_prompt(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
    peer_id: &str,
    account_id: &str,
    timeout: Duration,
) -> Result<StandbyPrimeExec> {
    if crate::tmux::is_test_tmux_isolation_active()
        && acc.executable.is_none()
        && peer_cfg.executable.is_none()
    {
        return Ok(StandbyPrimeExec::SkippedTestIsolation);
    }

    let tmp_dir = std::env::temp_dir().join(format!(
        "peerswarm-prime-{}-{}-{}",
        peer_id,
        account_id,
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp_dir)?;
    let _guard = StandbyPrimeDirGuard(tmp_dir.clone());

    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let (exe, args) = build_standby_prime_args(peer_cfg, acc)?;
    let mut cmd = std::process::Command::new(&exe);
    cmd.args(&args)
        .current_dir(&tmp_dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .env_remove("TMUX")
        .env_remove("TMUX_TMPDIR")
        .env_remove("PEERSWARM_TMUX_SOCKET");
    for (k, v) in &peer_cfg.env {
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    for k in &acc.unset_env {
        cmd.env_remove(k);
    }
    if peer_cfg.cli == "grok"
        && !peer_cfg.env.contains_key("GROK_HOME")
        && !acc.env.contains_key("GROK_HOME")
    {
        if let Some(ref pdir) = acc.profile_dir {
            if !pdir.trim().is_empty() {
                cmd.env("GROK_HOME", expand_standby_env_value(pdir, &home));
            }
        }
    }
    for (k, v) in &acc.env {
        if peer_cfg.cli == "claude" && k == "CLAUDE_CONFIG_DIR" {
            continue;
        }
        cmd.env(k, expand_standby_env_value(v, &home));
    }
    if peer_cfg.cli == "claude" {
        let claude_cfg_dir = tmp_dir.join("claude-cfg");
        std::fs::create_dir_all(&claude_cfg_dir)?;
        let seed = serde_json::json!({
            "hasCompletedOnboarding": true,
            "theme": "dark",
            "bypassPermissionsModeAccepted": true,
            "projects": {
                tmp_dir.display().to_string(): {
                    "hasTrustDialogAccepted": true
                }
            }
        });
        std::fs::write(
            claude_cfg_dir.join(".claude.json"),
            serde_json::to_string(&seed)?,
        )?;
        let creds_dir = acc
            .env
            .get("CLAUDE_SECURESTORAGE_CONFIG_DIR")
            .or_else(|| acc.env.get("CLAUDE_CONFIG_DIR"))
            .map(|v| expand_tilde_path(v, &home))
            .unwrap_or_else(|| home.join(".claude"));
        cmd.env("CLAUDE_CONFIG_DIR", &claude_cfg_dir)
            .env("CLAUDE_SECURESTORAGE_CONFIG_DIR", &creds_dir);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| anyhow::anyhow!("spawning standby prime prompt `{exe}`: {e}"))?;
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let out_reader = thread::spawn(move || {
        use std::io::Read;
        let mut buf = String::new();
        if let Some(mut s) = stdout {
            let _ = s.read_to_string(&mut buf);
        }
        buf
    });
    let err_reader = thread::spawn(move || {
        use std::io::Read;
        let mut buf = String::new();
        if let Some(mut s) = stderr {
            let _ = s.read_to_string(&mut buf);
        }
        buf
    });

    let started = std::time::Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if started.elapsed() >= timeout {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                thread::sleep(Duration::from_millis(100));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    let out_txt = out_reader.join().unwrap_or_default();
    let err_txt = err_reader.join().unwrap_or_default();
    let Some(status) = status else {
        anyhow::bail!("standby prime prompt `{exe}` timed out after {}s", timeout.as_secs());
    };
    if !status.success() {
        let diag = err_txt.trim();
        let fallback = out_txt.trim();
        let detail = if !diag.is_empty() { diag } else { fallback };
        let short: String = detail.chars().take(240).collect();
        anyhow::bail!(
            "standby prime prompt `{exe}` exited with {status}: {short}"
        );
    }
    Ok(StandbyPrimeExec::Succeeded)
}

struct StandbyScratchGuard {
    socket: PathBuf,
    dir: PathBuf,
}

impl Drop for StandbyScratchGuard {
    fn drop(&mut self) {
        let _ = crate::tmux::tmux_command(None, Some(&self.socket))
            .arg("kill-server")
            .env_remove("TMUX")
            .env_remove("TMUX_TMPDIR")
            .output();
        for _ in 0..6 {
            if !self.dir.exists() {
                break;
            }
            if std::fs::remove_dir_all(&self.dir).is_ok() {
                break;
            }
            thread::sleep(Duration::from_millis(150));
        }
    }
}

fn run_standby_tmux(socket: &Path, args: &[&str]) -> Result<std::process::Output> {
    crate::tmux::tmux_command(None, Some(socket))
        .args(args)
        .env_remove("TMUX")
        .env_remove("TMUX_TMPDIR")
        .output()
        .map_err(|e| anyhow::anyhow!("running standby tmux {:?}: {e}", args))
}

fn standby_account_due(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    now: DateTime<Utc>,
) -> bool {
    let interval = ws.config.budget.standby_probe_interval_secs as i64;
    if interval <= 0 {
        return false;
    }
    if crate::accounts::active_account_id(conn, peer_id)
        .map(|a| a == account_id)
        .unwrap_or(false)
    {
        return false;
    }
    let retry_backoff = interval.min(3600).max(300);
    let last_attempt = get_meta(conn, &standby_attempt_key(peer_id, account_id))
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));
    #[allow(clippy::type_complexity)]
    let row: Option<(Option<f64>, Option<String>, Option<f64>, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT weekly_remaining_pct, weekly_resets_at, five_hour_remaining_pct, five_hour_resets_at, last_checked_at
             FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .ok()
        .flatten();
    let Some((weekly_val, weekly_resets_at, five_hour_val, five_hour_resets_at, last_checked_at)) = row else {
        return !last_attempt.is_some_and(|att| (0..retry_backoff).contains(&(now - att).num_seconds()));
    };
    let weekly_reset_dt = weekly_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));
    let five_hour_reset_dt = five_hour_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));

    // If the standby account's weekly OR 5-hour reset window already passed, probe promptly so
    // its fresh reset timestamp enters the pool immediately (even when 5h was 100%, because the
    // dashboard marks any window with `observed_at <= reset <= now` as `reset` and suppresses
    // combined projections until re-read). An attempt that occurred *before* the reset rolled over
    // never blocks the post-reset refresh; post-reset retries use a shorter 5m backoff.
    let expired_weekly = weekly_reset_dt.filter(|&dt| dt <= now);
    let expired_five_hour = five_hour_val.and(five_hour_reset_dt.filter(|&dt| dt <= now));
    let latest_expired_reset = match (expired_weekly, expired_five_hour) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    if let Some(reset_at) = latest_expired_reset {
        let post_reset_backoff = retry_backoff.min(300);
        if let Some(att) = last_attempt {
            if att >= reset_at && (0..post_reset_backoff).contains(&(now - att).num_seconds()) {
                return false;
            }
        }
        return true;
    }

    if last_attempt.is_some_and(|att| (0..retry_backoff).contains(&(now - att).num_seconds())) {
        return false;
    }

    // Idle `agy` accounts at 100% 5h report a rolling `five_hour_resets_at = now + 5h` (shorter
    // than the default 6h standby interval). Proactively refresh within 10m of expiry when full
    // so the rolling timestamp advances before `dashboard.html` ever flashes `state = 'reset'`.
    if five_hour_val.is_some_and(|h| h >= 99.9)
        && five_hour_reset_dt.is_some_and(|dt| dt > now && (dt - now).num_seconds() <= 600)
    {
        return true;
    }

    // If standby reset-timer priming is enabled and the standby account is sitting at ~100%
    // weekly with a missing or floating (`~last_checked + 7d`) reset timer and hasn't been
    // primed yet, probe promptly so `probe_standby_account` can start its reset clock.
    if ws.config.budget.prime_standby_on_reset && weekly_val.is_some_and(|w| w >= 99.9) {
        let last_checked_dt = last_checked_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or(now);
        let last_primed = load_standby_prime_record(conn, peer_id, account_id);
        let last_prime_attempt = get_meta(conn, &standby_prime_attempt_key(peer_id, account_id))
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        if standby_needs_reset_prime(
            weekly_val,
            weekly_reset_dt,
            weekly_val,
            five_hour_val,
            weekly_reset_dt,
            last_primed.as_ref(),
            last_prime_attempt,
            last_checked_dt,
            now,
        )
        .is_some()
        {
            return true;
        }
    }

    if meta_time_within_at(conn, &standby_probe_key(peer_id, account_id), interval, now) {
        return false;
    }
    if weekly_val.is_none() {
        return true;
    }
    let last_fresh = observed_time(conn, &observed_key(peer_id, account_id, "weekly"), weekly_val)
        .or_else(|| {
            last_checked_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc))
        });
    match last_fresh {
        Some(at) => (now - at).num_seconds() >= interval,
        None => true,
    }
}

fn expand_standby_env_value(raw: &str, home: &Path) -> String {
    if raw.starts_with("~/") || raw == "~" {
        expand_tilde_path(raw, home).display().to_string()
    } else {
        raw.to_string()
    }
}

fn build_standby_shell_cmd(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
    tmp_dir: &Path,
    claude_cfg_dir: &Path,
) -> Result<String> {
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let mut parts: Vec<String> = vec![
        "unset TMUX TMUX_TMPDIR PEERSWARM_TMUX_SOCKET".to_string(),
    ];
    for (k, v) in &peer_cfg.env {
        parts.push(format!(
            "export {}={}",
            k,
            tmux::shell_quote(&expand_standby_env_value(v, &home))
        ));
    }
    if !acc.unset_env.is_empty() {
        parts.push(format!("unset {}", acc.unset_env.join(" ")));
    }
    for (k, v) in &acc.env {
        if peer_cfg.cli == "claude" && k == "CLAUDE_CONFIG_DIR" {
            continue;
        }
        parts.push(format!(
            "export {}={}",
            k,
            tmux::shell_quote(&expand_standby_env_value(v, &home))
        ));
    }

    let exe = acc
        .executable
        .as_deref()
        .or(peer_cfg.executable.as_deref())
        .unwrap_or(peer_cfg.cli.as_str());
    let mut argv: Vec<String> = match peer_cfg.cli.as_str() {
        "claude" => {
            std::fs::create_dir_all(claude_cfg_dir)?;
            let seed = serde_json::json!({
                "hasCompletedOnboarding": true,
                "theme": "dark",
                "bypassPermissionsModeAccepted": true,
                "projects": {
                    tmp_dir.display().to_string(): {
                        "hasTrustDialogAccepted": true
                    }
                }
            });
            std::fs::write(
                claude_cfg_dir.join(".claude.json"),
                serde_json::to_string(&seed)?,
            )?;
            let creds_dir = acc
                .env
                .get("CLAUDE_SECURESTORAGE_CONFIG_DIR")
                .or_else(|| acc.env.get("CLAUDE_CONFIG_DIR"))
                .map(|v| expand_tilde_path(v, &home))
                .unwrap_or_else(|| home.join(".claude"));
            parts.push(format!(
                "export CLAUDE_CONFIG_DIR={} CLAUDE_SECURESTORAGE_CONFIG_DIR={}",
                tmux::shell_quote(&claude_cfg_dir.display().to_string()),
                tmux::shell_quote(&creds_dir.display().to_string()),
            ));
            vec![exe.to_string(), "--dangerously-skip-permissions".to_string()]
        }
        "agy" => {
            if peer_cfg.yolo {
                vec![exe.to_string(), "--dangerously-skip-permissions".to_string()]
            } else {
                vec![exe.to_string()]
            }
        }
        "codex" => {
            if peer_cfg.yolo {
                vec![exe.to_string(), "--dangerously-skip-permissions".to_string()]
            } else {
                vec![exe.to_string()]
            }
        }
        other => anyhow::bail!("standby probe unsupported for cli '{other}'"),
    };
    argv.extend(acc.extra_args.clone());

    let cmd_str = argv
        .iter()
        .map(|a| tmux::shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    parts.push(format!(
        "cd {} && exec {cmd_str}",
        tmux::shell_quote(&tmp_dir.display().to_string())
    ));
    let inner = parts.join("; ");
    Ok(format!("bash -lc {}", tmux::shell_quote(&inner)))
}

fn tag_standby_source(parsed: &mut ParsedUsage, now: DateTime<Utc>) {
    parsed.source = "standby_probe".to_string();
    if parsed.observed_at.is_none() {
        parsed.observed_at = Some(now);
    }
    if let Some(ref mut paid) = parsed.paid {
        match paid {
            PaidReading::Balance { source, .. } => *source = "standby_probe".to_string(),
            PaidReading::Spending { source, .. } => *source = "standby_probe".to_string(),
        }
    }
}

fn merge_claude_standby_readings(
    cache: Option<ParsedUsage>,
    screen: Option<ParsedUsage>,
) -> Option<ParsedUsage> {
    match (cache, screen) {
        (Some(mut c), Some(s)) => {
            if c.weekly_remaining_pct.is_none() {
                c.weekly_remaining_pct = s.weekly_remaining_pct;
            }
            if c.weekly_resets_at.is_none() {
                c.weekly_resets_at = s.weekly_resets_at;
            }
            if c.five_hour_remaining_pct.is_none() {
                c.five_hour_remaining_pct = s.five_hour_remaining_pct;
            }
            if c.five_hour_resets_at.is_none() {
                c.five_hour_resets_at = s.five_hour_resets_at;
            }
            if c.secondary_pool_remaining_pct.is_none() {
                c.secondary_pool_remaining_pct = s.secondary_pool_remaining_pct;
            }
            match (&mut c.paid, s.paid) {
                (None, Some(sp)) => c.paid = Some(sp),
                (
                    Some(PaidReading::Spending { reset_at, .. }),
                    Some(PaidReading::Spending {
                        reset_at: Some(sr), ..
                    }),
                ) if reset_at.is_none() => {
                    *reset_at = Some(sr);
                }
                _ => {}
            }
            Some(c)
        }
        (Some(c), None) => Some(c),
        (None, Some(s)) => Some(s),
        (None, None) => None,
    }
}

pub(crate) const STANDBY_LOGIN_REQUIRED_NOTE: &str = "standby account credentials require login";

pub(crate) fn is_standby_login_required_note(note: &str) -> bool {
    let lower = note.to_ascii_lowercase();
    lower.contains("credentials require login")
        || lower.contains("requires login")
        || lower.contains("not logged in")
}

fn standby_screen_needs_login(screen: &str) -> bool {
    let lower = screen.to_ascii_lowercase();
    lower.contains("select login method")
        || lower.contains("paste code here")
        || lower.contains("sign in with")
        || lower.contains("not logged in")
        || lower.contains("please run /login")
        || lower.contains("please log in")
        || lower.contains("please sign in")
        || lower.contains("authentication failed")
        || lower.contains("session expired")
}

fn standby_screen_is_ready(cli: &str, screen: &str) -> bool {
    if standby_screen_needs_login(screen) {
        return false;
    }
    match cli {
        "claude" => screen
            .lines()
            .any(|l| l.trim_start().starts_with('❯')),
        "agy" => {
            agy_usage_screen_closed(screen)
                || screen.lines().any(|l| {
                    let t = l.trim_start();
                    t == ">" || t == "❯" || t.starts_with("> ") || t.starts_with("❯ ")
                })
        }
        "codex" => screen.lines().any(|l| {
            let t = l.trim_start();
            t.starts_with('›') || t.starts_with('❯')
        }),
        _ => false,
    }
}

fn standby_screen_has_trust_dialog(screen: &str) -> bool {
    let lower = screen.to_ascii_lowercase();
    lower.contains("yes, i trust this folder")
        || lower.contains("do you trust the contents of this directory")
        || lower.contains("trust this folder")
}

fn probe_standby_via_scratch_tmux(
    peer_cfg: &crate::config::PeerConfig,
    acc: &crate::config::AccountConfig,
    peer_id: &str,
    account_id: &str,
) -> Result<std::result::Result<ParsedUsage, String>> {
    let tmp_dir = std::env::temp_dir().join(format!(
        "peerswarm-standby-{}-{}-{}",
        peer_id,
        account_id,
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp_dir)?;
    let socket = tmp_dir.join("standby.sock");
    let claude_cfg_dir = tmp_dir.join("claude-cfg");
    let _guard = StandbyScratchGuard {
        socket: socket.clone(),
        dir: tmp_dir.clone(),
    };

    let shell_cmd = build_standby_shell_cmd(peer_cfg, acc, &tmp_dir, &claude_cfg_dir)?;
    let spawn_out = run_standby_tmux(
        &socket,
        &[
            "-f",
            "/dev/null",
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{pane_id}",
            "-x",
            "90",
            "-y",
            "50",
            "-s",
            "standby",
            &shell_cmd,
        ],
    )?;
    if !spawn_out.status.success() {
        let stderr = String::from_utf8_lossy(&spawn_out.stderr).trim().to_string();
        anyhow::bail!("failed to spawn standby tmux session: {stderr}");
    }
    let standby_pane = String::from_utf8_lossy(&spawn_out.stdout).trim().to_string();
    if !tmux::is_tmux_pane_id(&standby_pane) {
        anyhow::bail!("standby tmux new-session returned unexpected pane id '{standby_pane}'");
    }

    // 1. Wait for interactive prompt (max 18s).
    let start = std::time::Instant::now();
    let mut ready = false;
    let mut trust_acked = false;
    while start.elapsed() < Duration::from_secs(18) {
        thread::sleep(Duration::from_millis(350));
        let cap = run_standby_tmux(&socket, &["capture-pane", "-p", "-t", &standby_pane])?;
        if !cap.status.success() {
            return Ok(Err("standby CLI exited before prompt became ready".to_string()));
        }
        let screen = String::from_utf8_lossy(&cap.stdout).to_string();
        if standby_screen_needs_login(&screen) {
            return Ok(Err(STANDBY_LOGIN_REQUIRED_NOTE.to_string()));
        }
        if !trust_acked && standby_screen_has_trust_dialog(&screen) {
            let _ = run_standby_tmux(&socket, &["send-keys", "-t", &standby_pane, "Enter"]);
            trust_acked = true;
            continue;
        }
        if standby_screen_is_ready(&peer_cfg.cli, &screen) {
            ready = true;
            break;
        }
    }
    if !ready {
        return Ok(Err("timed out waiting for standby CLI prompt".to_string()));
    }

    // 2. Send `/usage` (claude/agy) or `/status` (codex).
    let usage_cmd = if peer_cfg.cli == "codex" {
        "/status"
    } else {
        "/usage"
    };
    let _ = run_standby_tmux(&socket, &["send-keys", "-t", &standby_pane, "-l", usage_cmd])?;
    thread::sleep(Duration::from_millis(250));
    let _ = run_standby_tmux(&socket, &["send-keys", "-t", &standby_pane, "Enter"])?;
    if peer_cfg.cli == "agy" {
        thread::sleep(Duration::from_millis(350));
        if let Ok(cap) = run_standby_tmux(&socket, &["capture-pane", "-p", "-t", &standby_pane]) {
            let scr = String::from_utf8_lossy(&cap.stdout);
            if agy_usage_screen(&scr).is_none() {
                let _ = run_standby_tmux(&socket, &["send-keys", "-t", &standby_pane, "Enter"]);
            }
        }
    }

    // 3. Poll for parsed reading (max 12s).
    let read_start = std::time::Instant::now();
    let tmp_dir_str = tmp_dir.display().to_string();
    let mut parsed_opt: Option<ParsedUsage> = None;
    let mut screen_fallback: Option<ParsedUsage> = None;

    while read_start.elapsed() < Duration::from_secs(12) {
        thread::sleep(Duration::from_millis(400));
        let captured_at = Utc::now();
        let cap = run_standby_tmux(&socket, &["capture-pane", "-p", "-t", &standby_pane])?;
        if !cap.status.success() {
            break;
        }
        let screen = String::from_utf8_lossy(&cap.stdout).to_string();
        match peer_cfg.cli.as_str() {
            "claude" => {
                let refreshing = screen.contains("Refreshing usage")
                    || screen.contains("Loading usage data");
                if refreshing && read_start.elapsed() < Duration::from_secs(8) {
                    continue;
                }
                let scr = parse_claude_usage(&screen, captured_at).map(|mut r| {
                    r.paid = claude_spending(&screen, captured_at);
                    r
                });
                let cache = std::fs::read_to_string(claude_cfg_dir.join(".claude.json"))
                    .ok()
                    .and_then(|raw| {
                        parse_claude_cached_usage_json(
                            &raw,
                            account_id,
                            true,
                            &[tmp_dir_str.clone()],
                            Utc::now(),
                        )
                    });
                if cache.is_some() {
                    parsed_opt = merge_claude_standby_readings(cache, scr);
                    break;
                }
                if scr.is_some() {
                    // Give Claude one short beat to flush `.claude.json` with exact RFC3339 timestamps.
                    if screen_fallback.is_some() || read_start.elapsed() >= Duration::from_secs(6) {
                        parsed_opt = scr;
                        break;
                    }
                    screen_fallback = scr;
                }
            }
            "agy" => {
                let reading = agy_usage_screen(&screen)
                    .and_then(|u| agy_screen_reading(&u.text, captured_at))
                    .or_else(|| {
                        parse_agy_usage(&screen, captured_at).map(|r| ParsedUsage {
                            paid: agy_screen_credits(&screen, captured_at),
                            ..r
                        })
                    });
                if let Some(r) = reading {
                    parsed_opt = Some(r);
                    break;
                }
            }
            "codex" => {
                if let Some(r) = parse_codex_usage(&screen, captured_at) {
                    parsed_opt = Some(r);
                    break;
                }
            }
            _ => break,
        }
    }

    match parsed_opt.or(screen_fallback) {
        Some(parsed) => Ok(Ok(parsed)),
        None => Ok(Err(format!("no quota reading parsed after {usage_cmd}"))),
    }
}

/// Briefly spawns an isolated ephemeral CLI inside a private scratch tmux server (or runs
/// `usage --json` for Antigravity) for a single inactive (standby) account, reads its live quota +
/// reset timestamp + credits, persists them with `source = "standby_probe"`, and unconditionally
/// tears down any ephemeral server. When `budget.prime_standby_on_reset` is enabled and the
/// standby account just reset to ~100% (or reports a missing/floating unstarted weekly reset
/// clock), sends one minimal dummy prompt via the standby CLI and re-probes so the vendor starts
/// its next reset timer immediately. Never touches the live coordinator session or host `~/.claude.json`.
pub fn probe_standby_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<StandbyProbeOutcome> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        anyhow::bail!("unknown peer '{peer_id}'");
    };
    if !matches!(peer_cfg.cli.as_str(), "claude" | "agy" | "codex" | "grok") {
        return Ok(StandbyProbeOutcome {
            peer_id: peer_id.to_string(),
            account_id: account_id.to_string(),
            probed: false,
            skipped: true,
            weekly_remaining_pct: None,
            five_hour_remaining_pct: None,
            weekly_resets_at: None,
            paid_captured: false,
            primed: false,
            prime_reason: None,
            note: format!("unsupported cli '{}'", peer_cfg.cli),
        });
    }
    let accounts = peer_cfg.effective_accounts();
    let Some(acc) = accounts.iter().find(|a| a.id == account_id) else {
        anyhow::bail!("unknown account '{account_id}' for peer '{peer_id}'");
    };
    if crate::accounts::active_account_id(conn, peer_id)? == account_id {
        return Ok(StandbyProbeOutcome {
            peer_id: peer_id.to_string(),
            account_id: account_id.to_string(),
            probed: false,
            skipped: true,
            weekly_remaining_pct: None,
            five_hour_remaining_pct: None,
            weekly_resets_at: None,
            paid_captured: false,
            primed: false,
            prime_reason: None,
            note: "account is currently active; use live usage refresh instead".to_string(),
        });
    }

    // Capture prior standby quota state BEFORE recording the fresh reading so we can detect
    // reset transitions (<95% -> 100%, expired reset rollover, or forward-sliding reset timers).
    let (prev_weekly_pct, prev_weekly_resets_at): (Option<f64>, Option<DateTime<Utc>>) = conn
        .query_row(
            "SELECT weekly_remaining_pct, weekly_resets_at FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
            params![peer_id, account_id],
            |r| Ok((r.get::<_, Option<f64>>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?
        .map(|(w, r)| {
            (
                w,
                r.as_deref()
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc)),
            )
        })
        .unwrap_or((None, None));

    let _ = set_meta(conn, &standby_attempt_key(peer_id, account_id), &now_iso());

    // Fast, exact non-interactive CLI path for Antigravity (`agy usage --json`) and Grok
    // (`grok usage --json`); falls back to scratch tmux for Claude, Codex, or older Agy binaries.
    let mut used_cli_json = false;
    let mut parsed = if peer_cfg.cli == "grok" {
        if let Some(p) = probe_grok_cli_usage_json(peer_cfg, acc, Duration::from_secs(15)) {
            used_cli_json = true;
            p
        } else {
            return Ok(StandbyProbeOutcome {
                peer_id: peer_id.to_string(),
                account_id: account_id.to_string(),
                probed: false,
                skipped: false,
                weekly_remaining_pct: None,
                five_hour_remaining_pct: None,
                weekly_resets_at: None,
                paid_captured: false,
                primed: false,
                prime_reason: None,
                note: "grok usage --json returned no reading".to_string(),
            });
        }
    } else if peer_cfg.cli == "agy" {
        if let Some(p) = probe_agy_cli_usage_json(peer_cfg, acc, Duration::from_secs(15)) {
            used_cli_json = true;
            p
        } else {
            match probe_standby_via_scratch_tmux(peer_cfg, acc, peer_id, account_id)? {
                Ok(p) => p,
                Err(note) => {
                    if is_standby_login_required_note(&note) {
                        let _ = emit_standby_login_required_notice(ws, conn, peer_id, account_id, &note);
                    }
                    return Ok(StandbyProbeOutcome {
                        peer_id: peer_id.to_string(),
                        account_id: account_id.to_string(),
                        probed: false,
                        skipped: false,
                        weekly_remaining_pct: None,
                        five_hour_remaining_pct: None,
                        weekly_resets_at: None,
                        paid_captured: false,
                        primed: false,
                        prime_reason: None,
                        note,
                    });
                }
            }
        }
    } else {
        match probe_standby_via_scratch_tmux(peer_cfg, acc, peer_id, account_id)? {
            Ok(p) => p,
            Err(note) => {
                if is_standby_login_required_note(&note) {
                    let _ = emit_standby_login_required_notice(ws, conn, peer_id, account_id, &note);
                }
                return Ok(StandbyProbeOutcome {
                    peer_id: peer_id.to_string(),
                    account_id: account_id.to_string(),
                    probed: false,
                    skipped: false,
                    weekly_remaining_pct: None,
                    five_hour_remaining_pct: None,
                    weekly_resets_at: None,
                    paid_captured: false,
                    primed: false,
                    prime_reason: None,
                    note,
                });
            }
        }
    };

    let now = Utc::now();
    tag_standby_source(&mut parsed, now);
    record_usage_snapshot_at(conn, peer_id, account_id, &parsed, now_iso())?;
    let _ = clear_standby_login_required_notice(conn, peer_id, account_id);
    set_meta(conn, &standby_probe_key(peer_id, account_id), &now_iso())?;
    let probe_label = if used_cli_json {
        "Standby probe (usage --json)"
    } else {
        "Standby probe"
    };
    let msg = format!(
        "{probe_label} for {peer_id}[{account_id}]: weekly={} 5h={} resets={} paid={}",
        fmt_opt_pct(parsed.weekly_remaining_pct),
        fmt_opt_pct(parsed.five_hour_remaining_pct),
        parsed.weekly_resets_at.as_deref().unwrap_or("-"),
        parsed.paid.is_some(),
    );
    let _ = log_event(conn, "usage.standby_probe", peer_id, &msg, None);

    let mut note = if used_cli_json {
        "ok (usage --json)".to_string()
    } else {
        "ok".to_string()
    };
    let mut primed = false;
    let mut prime_reason_str: Option<String> = None;

    // If this standby account just reset to ~100% (or reports a missing/floating unstarted weekly
    // reset timer), send one minimal dummy prompt via its isolated CLI so the provider starts the
    // next reset clock immediately rather than leaving it unstarted until failover.
    if ws.config.budget.prime_standby_on_reset
        && crate::accounts::active_account_id(conn, peer_id)? != account_id
    {
        let new_weekly_reset_dt = parsed
            .weekly_resets_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let last_primed = load_standby_prime_record(conn, peer_id, account_id);
        let last_prime_attempt = get_meta(conn, &standby_prime_attempt_key(peer_id, account_id))
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        if let Some(reason) = standby_needs_reset_prime(
            prev_weekly_pct,
            prev_weekly_resets_at,
            parsed.weekly_remaining_pct,
            parsed.five_hour_remaining_pct,
            new_weekly_reset_dt,
            last_primed.as_ref(),
            last_prime_attempt,
            now,
            now,
        ) {
            let _ = set_meta(conn, &standby_prime_attempt_key(peer_id, account_id), &now_iso());
            match run_standby_prime_prompt(
                peer_cfg,
                acc,
                peer_id,
                account_id,
                Duration::from_secs(60),
            ) {
                Ok(StandbyPrimeExec::Succeeded) => {
                    // Re-probe once right after priming so the newly locked-in reset timestamp
                    // enters SQLite immediately.
                    let refreshed = if used_cli_json && peer_cfg.cli == "grok" {
                        probe_grok_cli_usage_json(peer_cfg, acc, Duration::from_secs(15))
                    } else if used_cli_json {
                        probe_agy_cli_usage_json(peer_cfg, acc, Duration::from_secs(15))
                    } else {
                        thread::sleep(Duration::from_secs(1));
                        probe_standby_via_scratch_tmux(peer_cfg, acc, peer_id, account_id)
                            .ok()
                            .and_then(|r| r.ok())
                    };
                    if let Some(mut fresh) = refreshed {
                        if crate::accounts::active_account_id(conn, peer_id)? != account_id {
                            let refreshed_now = Utc::now();
                            tag_standby_source(&mut fresh, refreshed_now);
                            let _ = record_usage_snapshot_at(
                                conn,
                                peer_id,
                                account_id,
                                &fresh,
                                now_iso(),
                            );
                            let _ = set_meta(
                                conn,
                                &standby_probe_key(peer_id, account_id),
                                &now_iso(),
                            );
                            parsed = fresh;
                        }
                    }
                    let _ = save_standby_prime_record(
                        conn,
                        peer_id,
                        account_id,
                        Utc::now(),
                        parsed.weekly_resets_at.as_deref(),
                    );
                    primed = true;
                    prime_reason_str = Some(reason.as_str().to_string());
                    note = format!("{note}; primed ({})", reason.as_str());
                    let prime_msg = format!(
                        "Primed standby reset timer for {peer_id}[{account_id}] ({}): weekly={} 5h={} resets={}",
                        reason.as_str(),
                        fmt_opt_pct(parsed.weekly_remaining_pct),
                        fmt_opt_pct(parsed.five_hour_remaining_pct),
                        parsed.weekly_resets_at.as_deref().unwrap_or("-"),
                    );
                    let _ = log_event(conn, "usage.standby_prime", peer_id, &prime_msg, None);
                }
                Ok(StandbyPrimeExec::SkippedTestIsolation) => {}
                Err(err) => {
                    let short: String = err.to_string().chars().take(180).collect();
                    note = format!("{note}; prime failed: {short}");
                    let _ = log_event(
                        conn,
                        "usage.standby_prime_failed",
                        peer_id,
                        &format!(
                            "Standby reset timer prime failed for {peer_id}[{account_id}] ({}): {short}",
                            reason.as_str()
                        ),
                        None,
                    );
                }
            }
        }
    }

    Ok(StandbyProbeOutcome {
        peer_id: peer_id.to_string(),
        account_id: account_id.to_string(),
        probed: true,
        skipped: false,
        weekly_remaining_pct: parsed.weekly_remaining_pct,
        five_hour_remaining_pct: parsed.five_hour_remaining_pct,
        weekly_resets_at: parsed.weekly_resets_at,
        paid_captured: parsed.paid.is_some(),
        primed,
        prime_reason: prime_reason_str,
        note,
    })
}

/// Probes all configured standby (non-active) accounts that are due (or all matching accounts when
/// `force = true`), briefly spawning each CLI in an isolated scratch tmux server and tearing it
/// down immediately after reading quota/credits.
pub fn probe_due_standby_accounts(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    account_filter: Option<&str>,
    force: bool,
) -> Result<Vec<StandbyProbeOutcome>> {
    if !force && ws.config.budget.standby_probe_interval_secs == 0 {
        return Ok(Vec::new());
    }
    let mut outcomes = Vec::new();
    let now = Utc::now();
    let mut peer_ids: Vec<&String> = ws.config.peers.keys().collect();
    peer_ids.sort();

    for peer_id in peer_ids {
        if let Some(pf) = peer_filter {
            if peer_id != pf {
                continue;
            }
        }
        let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
            continue;
        };
        if !matches!(peer_cfg.cli.as_str(), "claude" | "agy" | "codex" | "grok") {
            continue;
        }
        let accounts = peer_cfg.effective_accounts();
        if accounts.len() <= 1 && account_filter.is_none() {
            continue;
        }
        let active_id = crate::accounts::active_account_id(conn, peer_id)?;
        for acc in &accounts {
            if let Some(af) = account_filter {
                if acc.id != af {
                    continue;
                }
            }
            if acc.id == active_id {
                if account_filter.is_some() {
                    outcomes.push(StandbyProbeOutcome {
                        peer_id: peer_id.clone(),
                        account_id: acc.id.clone(),
                        probed: false,
                        skipped: true,
                        weekly_remaining_pct: None,
                        five_hour_remaining_pct: None,
                        weekly_resets_at: None,
                        paid_captured: false,
                        primed: false,
                        prime_reason: None,
                        note: "account is currently active; use live usage refresh instead"
                            .to_string(),
                    });
                }
                continue;
            }
            if !force && !standby_account_due(ws, conn, peer_id, &acc.id, now) {
                continue;
            }
            match probe_standby_account(ws, conn, peer_id, &acc.id) {
                Ok(out) => outcomes.push(out),
                Err(err) => outcomes.push(StandbyProbeOutcome {
                    peer_id: peer_id.clone(),
                    account_id: acc.id.clone(),
                    probed: false,
                    skipped: false,
                    weekly_remaining_pct: None,
                    five_hour_remaining_pct: None,
                    weekly_resets_at: None,
                    paid_captured: false,
                    primed: false,
                    prime_reason: None,
                    note: format!("error: {err}"),
                }),
            }
        }
    }
    Ok(outcomes)
}

pub(crate) const TOKEN_CURSORS_CANON_META_KEY: &str = "usage.token_cursors_canonicalized.v1";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenCursorDedupStats {
    pub merged_groups: usize,
    pub deleted_rows: usize,
    pub rewritten_rows: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenDeltaDedupStats {
    pub total_before: usize,
    pub duplicate_rows: usize,
    pub total_after: usize,
    pub agy_reattributed_rows: usize,
}

/// Resolve symlinks and relative segments for `token_cursors.file_path` so symlinked overlay
/// homes (e.g. `agy2-home/.claude -> ~/.claude`) share one canonical cursor row.
pub(crate) fn canonical_cursor_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Canonicalize a stored `token_cursors.file_path` even when the leaf file has been rotated or
/// deleted, by walking up to the deepest existing ancestor directory and caching resolved prefixes.
fn canonical_cursor_path_for_dedup(
    path: &Path,
    ancestor_cache: &mut std::collections::HashMap<PathBuf, PathBuf>,
) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let mut suffix: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = path;
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            suffix.push(name.to_os_string());
        }
        if parent.as_os_str().is_empty() {
            break;
        }
        if let Some(cached) = ancestor_cache.get(parent) {
            let mut out = cached.clone();
            for comp in suffix.iter().rev() {
                out.push(comp);
            }
            return out;
        }
        if let Ok(canon_parent) = std::fs::canonicalize(parent) {
            ancestor_cache.insert(parent.to_path_buf(), canon_parent.clone());
            let mut out = canon_parent;
            for comp in suffix.iter().rev() {
                out.push(comp);
            }
            return out;
        }
        cur = parent;
    }
    path.to_path_buf()
}

#[cfg(unix)]
fn passwd_home_dir() -> Option<PathBuf> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt;
    // SAFETY: `geteuid` and `sysconf` have no preconditions or memory side effects.
    let uid = unsafe { libc::geteuid() };
    let mut buf_size = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
    if buf_size <= 0 {
        buf_size = 16384;
    }
    let mut size = (buf_size as usize).max(1024);
    for _ in 0..4 {
        let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let mut buf = vec![0u8; size];
        // SAFETY: `pwd`, `buf`, and `result` are valid writable buffers matching `buf.len()`,
        // and `pw_dir` points into `buf` only while `result` is non-null.
        let rc = unsafe {
            libc::getpwuid_r(
                uid,
                pwd.as_mut_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            size *= 2;
            continue;
        }
        if rc != 0 || result.is_null() {
            return None;
        }
        // SAFETY: `getpwuid_r` returned 0 with non-null `result`, initializing `pwd`.
        let pw_dir = unsafe { (*result).pw_dir };
        if pw_dir.is_null() {
            return None;
        }
        // SAFETY: `pw_dir` is a valid NUL-terminated string inside `buf`.
        let bytes = unsafe { CStr::from_ptr(pw_dir).to_bytes() };
        if bytes.is_empty() {
            return None;
        }
        return Some(PathBuf::from(OsStr::from_bytes(bytes)));
    }
    None
}

#[cfg(not(unix))]
fn passwd_home_dir() -> Option<PathBuf> {
    None
}

/// Prefer the passwd login home when `HOME` points to an Antigravity symlink-overlay home
/// (e.g. `~/.gemini/agy2-home`, where `.gemini/antigravity-cli` symlinks to
/// `antigravity-cli-birdwhiz` while `.claude`/`.codex`/`.grok` symlink to the login home).
/// Preserves intentional isolated `HOME` directories such as test temp homes.
pub(crate) fn resolve_usage_home_with_passwd(
    env_home: &Path,
    passwd_home: Option<&Path>,
) -> PathBuf {
    let Some(pw) = passwd_home else {
        return env_home.to_path_buf();
    };
    let env_canon = std::fs::canonicalize(env_home).unwrap_or_else(|_| env_home.to_path_buf());
    let pw_canon = std::fs::canonicalize(pw).unwrap_or_else(|_| pw.to_path_buf());
    if env_canon == pw_canon {
        return pw.to_path_buf();
    }
    // Overlay home nested inside `<login_home>/.gemini/...` (matches `agy2-home`).
    if env_canon.starts_with(pw_canon.join(".gemini")) {
        return pw.to_path_buf();
    }
    // Overlay home located elsewhere whose `.gemini/antigravity-cli` symlinks to a different
    // profile directory inside `<login_home>`.
    let env_agy = env_home.join(".gemini").join("antigravity-cli");
    let is_symlink = std::fs::symlink_metadata(&env_agy)
        .map(|m| m.file_type().is_symlink())
        .unwrap_or(false);
    if is_symlink {
        if let Ok(env_agy_canon) = std::fs::canonicalize(&env_agy) {
            let pw_agy = pw.join(".gemini").join("antigravity-cli");
            let pw_agy_canon = std::fs::canonicalize(&pw_agy).unwrap_or(pw_agy);
            if env_agy_canon.starts_with(&pw_canon) && env_agy_canon != pw_agy_canon {
                return pw.to_path_buf();
            }
        }
    }
    env_home.to_path_buf()
}

pub(crate) fn resolve_usage_home() -> PathBuf {
    let env_home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    resolve_usage_home_with_passwd(&env_home, passwd_home_dir().as_deref())
}

fn ensure_token_cursors_canonicalized(conn: &Connection) -> Result<()> {
    if get_meta(conn, TOKEN_CURSORS_CANON_META_KEY).as_deref() == Some("1") {
        return Ok(());
    }
    conn.execute_batch("SAVEPOINT ps_dedup_token_cursors")?;
    let res = (|| -> Result<()> {
        let _ = dedup_token_cursors_inner(conn)?;
        set_meta(conn, TOKEN_CURSORS_CANON_META_KEY, "1")?;
        Ok(())
    })();
    match res {
        Ok(()) => {
            conn.execute_batch("RELEASE SAVEPOINT ps_dedup_token_cursors")?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.execute_batch(
                "ROLLBACK TO SAVEPOINT ps_dedup_token_cursors; RELEASE SAVEPOINT ps_dedup_token_cursors",
            );
            Err(e)
        }
    }
}

/// Collapse legacy non-canonical/symlinked `token_cursors` rows into one canonical row per
/// resolved file path, preserving max `byte_offset`, max `last_total_tokens`, and newest
/// `updated_at`. Safe and idempotent to run repeatedly.
pub fn dedup_token_cursors(conn: &Connection) -> Result<TokenCursorDedupStats> {
    conn.execute_batch("SAVEPOINT ps_dedup_token_cursors_pub")?;
    match dedup_token_cursors_inner(conn) {
        Ok(stats) => {
            conn.execute_batch("RELEASE SAVEPOINT ps_dedup_token_cursors_pub")?;
            Ok(stats)
        }
        Err(e) => {
            let _ = conn.execute_batch(
                "ROLLBACK TO SAVEPOINT ps_dedup_token_cursors_pub; RELEASE SAVEPOINT ps_dedup_token_cursors_pub",
            );
            Err(e)
        }
    }
}

fn dedup_token_cursors_inner(conn: &Connection) -> Result<TokenCursorDedupStats> {
    struct RawCursorRow {
        file_path: String,
        peer_id: String,
        account_id: String,
        cli: String,
        byte_offset: i64,
        last_total_tokens: i64,
        updated_at: String,
    }

    let mut stmt = conn.prepare(
        "SELECT file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at
         FROM token_cursors",
    )?;
    let rows: Vec<RawCursorRow> = stmt
        .query_map([], |r| {
            Ok(RawCursorRow {
                file_path: r.get(0)?,
                peer_id: r.get(1)?,
                account_id: r.get(2)?,
                cli: r.get(3)?,
                byte_offset: r.get(4)?,
                last_total_tokens: r.get(5)?,
                updated_at: r.get(6)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);

    let mut ancestor_cache: std::collections::HashMap<PathBuf, PathBuf> =
        std::collections::HashMap::new();
    let mut groups: BTreeMap<String, Vec<RawCursorRow>> = BTreeMap::new();
    for row in rows {
        let canon = canonical_cursor_path_for_dedup(Path::new(&row.file_path), &mut ancestor_cache)
            .display()
            .to_string();
        groups.entry(canon).or_default().push(row);
    }

    let mut stats = TokenCursorDedupStats::default();
    let mut del_stmt = conn.prepare("DELETE FROM token_cursors WHERE file_path = ?1")?;
    let mut upsert_stmt = conn.prepare(
        "INSERT INTO token_cursors (file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(file_path) DO UPDATE SET
           peer_id = excluded.peer_id,
           account_id = excluded.account_id,
           cli = excluded.cli,
           byte_offset = excluded.byte_offset,
           last_total_tokens = excluded.last_total_tokens,
           updated_at = excluded.updated_at",
    )?;

    for (canon_key, group) in groups {
        if group.len() == 1 && group[0].file_path == canon_key {
            continue;
        }
        let winner = group
            .iter()
            .max_by(|a, b| {
                let ka = (
                    a.file_path == canon_key,
                    a.byte_offset,
                    a.last_total_tokens,
                    a.updated_at.as_str(),
                    std::cmp::Reverse(a.file_path.as_str()),
                );
                let kb = (
                    b.file_path == canon_key,
                    b.byte_offset,
                    b.last_total_tokens,
                    b.updated_at.as_str(),
                    std::cmp::Reverse(b.file_path.as_str()),
                );
                ka.cmp(&kb)
            })
            .expect("non-empty cursor group");
        let merged_offset = group.iter().map(|r| r.byte_offset).max().unwrap_or(0).max(0);
        let merged_total = group.iter().map(|r| r.last_total_tokens).max().unwrap_or(0);
        let merged_updated = group
            .iter()
            .map(|r| r.updated_at.as_str())
            .max()
            .unwrap_or("")
            .to_string();

        if group.len() > 1 {
            stats.merged_groups += 1;
        } else {
            stats.rewritten_rows += 1;
        }
        for row in &group {
            if row.file_path != canon_key {
                stats.deleted_rows += del_stmt.execute(params![row.file_path])?;
            }
        }
        upsert_stmt.execute(params![
            canon_key,
            winner.peer_id,
            winner.account_id,
            winner.cli,
            merged_offset,
            merged_total,
            merged_updated,
        ])?;
    }
    Ok(stats)
}

/// Deduplicate `token_deltas` rows caused by symlinked overlay-home double-ingestion (and
/// optionally reattribute surviving `agy` rows whose `session_id` lives exclusively in one
/// profile's `brain/` directory). Leaves `token_rollup_hourly` synchronized via existing
/// `trg_token_rollup_delete` / `trg_token_rollup_update` triggers.
pub fn dedup_token_deltas(
    conn: &Connection,
    agy_session_owners: &std::collections::HashMap<String, String>,
    dry_run: bool,
) -> Result<TokenDeltaDedupStats> {
    let cleanup_temps = |c: &Connection| {
        let _ = c.execute_batch(
            "DROP TABLE IF EXISTS temp._ps_td_dup_ids;
             DROP TABLE IF EXISTS temp._ps_td_agy_owners;",
        );
    };
    cleanup_temps(conn);
    let res = (|| -> Result<TokenDeltaDedupStats> {
        conn.execute_batch(
            "CREATE TEMP TABLE _ps_td_dup_ids (id INTEGER PRIMARY KEY);
             CREATE TEMP TABLE _ps_td_agy_owners (
                 session_id TEXT PRIMARY KEY,
                 owner_account_id TEXT NOT NULL
             );",
        )?;
        {
            let mut ins = conn.prepare(
                "INSERT INTO _ps_td_agy_owners (session_id, owner_account_id) VALUES (?1, ?2)",
            )?;
            for (sid, owner) in agy_session_owners {
                if !sid.is_empty() && !owner.is_empty() {
                    ins.execute(params![sid, owner])?;
                }
            }
        }
        let total_before: i64 =
            conn.query_row("SELECT COUNT(*) FROM token_deltas", [], |r| r.get(0))?;
        conn.execute_batch(
            "INSERT INTO _ps_td_dup_ids (id)
             SELECT id FROM (
                 SELECT
                     d.id,
                     ROW_NUMBER() OVER (
                         PARTITION BY d.peer_id, d.session_id,
                                      d.input_tokens, d.cache_read_tokens, d.cache_write_tokens,
                                      d.output_tokens, d.thinking_tokens, d.created_at
                         ORDER BY
                             CASE WHEN d.model NOT IN ('', 'claude', 'codex', 'agy', 'grok') THEN 0 ELSE 1 END,
                             CASE WHEN ao.owner_account_id IS NOT NULL AND d.account_id = ao.owner_account_id THEN 0 ELSE 1 END,
                             d.id ASC
                     ) AS rn
                 FROM token_deltas d
                 LEFT JOIN _ps_td_agy_owners ao
                     ON d.peer_id = 'agy' AND ao.session_id = d.session_id
                 WHERE d.session_id != ''
             )
             WHERE rn > 1;",
        )?;
        let duplicate_rows: i64 =
            conn.query_row("SELECT COUNT(*) FROM _ps_td_dup_ids", [], |r| r.get(0))?;
        let agy_reattributed_rows: i64 = conn.query_row(
            "SELECT COUNT(*)
             FROM token_deltas d
             INNER JOIN _ps_td_agy_owners ao
                 ON d.peer_id = 'agy' AND ao.session_id = d.session_id
             WHERE d.id NOT IN (SELECT id FROM _ps_td_dup_ids)
               AND d.account_id != ao.owner_account_id",
            [],
            |r| r.get(0),
        )?;

        if !dry_run && (duplicate_rows > 0 || agy_reattributed_rows > 0) {
            conn.execute_batch("SAVEPOINT ps_dedup_token_deltas")?;
            let apply_res = (|| -> Result<()> {
                if duplicate_rows > 0 {
                    conn.execute(
                        "DELETE FROM token_deltas WHERE id IN (SELECT id FROM _ps_td_dup_ids)",
                        [],
                    )?;
                }
                if agy_reattributed_rows > 0 {
                    conn.execute(
                        "UPDATE token_deltas
                         SET account_id = (
                             SELECT ao.owner_account_id
                             FROM _ps_td_agy_owners ao
                             WHERE ao.session_id = token_deltas.session_id
                         )
                         WHERE peer_id = 'agy'
                           AND EXISTS (
                               SELECT 1 FROM _ps_td_agy_owners ao
                               WHERE ao.session_id = token_deltas.session_id
                                 AND ao.owner_account_id != token_deltas.account_id
                           )",
                        [],
                    )?;
                }
                Ok(())
            })();
            match apply_res {
                Ok(()) => conn.execute_batch("RELEASE SAVEPOINT ps_dedup_token_deltas")?,
                Err(e) => {
                    let _ = conn.execute_batch(
                        "ROLLBACK TO SAVEPOINT ps_dedup_token_deltas; RELEASE SAVEPOINT ps_dedup_token_deltas",
                    );
                    return Err(e);
                }
            }
        }

        Ok(TokenDeltaDedupStats {
            total_before: total_before.max(0) as usize,
            duplicate_rows: duplicate_rows.max(0) as usize,
            total_after: (total_before - duplicate_rows).max(0) as usize,
            agy_reattributed_rows: agy_reattributed_rows.max(0) as usize,
        })
    })();
    cleanup_temps(conn);
    res
}

/// Incrementally tail local CLI session JSONL files for all configured peers.
/// Uses canonicalized byte-offset cursors in `token_cursors` so each poll takes <5ms with zero CLI interruption.
pub fn sync_token_usage(ws: &Workspace, conn: &Connection) -> Result<TokenSyncStats> {
    let home = resolve_usage_home();
    sync_token_usage_with_home(ws, conn, &home)
}

pub(crate) fn sync_token_usage_with_home(
    ws: &Workspace,
    conn: &Connection,
    home: &Path,
) -> Result<TokenSyncStats> {
    ensure_token_cursors_canonicalized(conn)?;
    let mut stats = TokenSyncStats::default();
    let scrub = |s: &str| crate::sessions::redact_secrets_for_workspace(ws, s);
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
                        tail_claude_jsonl(conn, peer_id, &account_id, &path, is_subagent, &scrub)?;
                    stats.deltas_recorded += n;
                    stats.total_new_tokens += toks;
                }
            }
            "codex" => {
                let files = discover_codex_jsonl_files(&home, &repo_str, session_id.as_deref());
                for path in files {
                    stats.files_scanned += 1;
                    let (n, toks, rl_updated) =
                        tail_codex_jsonl(conn, peer_id, &account_id, &path, &scrub)?;
                    stats.deltas_recorded += n;
                    stats.total_new_tokens += toks;
                    stats.codex_rate_limits_updated += rl_updated;
                }
            }
            "agy" => {
                let eff_accounts = peer_cfg.effective_accounts();
                let active_acc_cfg = eff_accounts.iter().find(|a| a.id == account_id);
                let active_profile_dir = agy_profile_dir_for_account(&home, active_acc_cfg);
                // Keep `peers.session_id` aligned with the active profile's live `--continue`
                // root conversation (from `<profile_dir>/cache/last_conversations.json`).
                if let Some(live_sid) =
                    resolve_agy_live_root_session_id_in(&active_profile_dir, ws, peer_id)
                {
                    if session_id.as_deref() != Some(live_sid.as_str()) {
                        let _ = conn.execute(
                            "UPDATE peers SET session_id = ?1 WHERE id = ?2",
                            params![live_sid, peer_id],
                        );
                    }
                }
                // Group configured accounts by canonical profile directory. Distinct profile
                // directories (e.g. primary `agy` vs secondary `agy2`) attribute tokens strictly
                // to their own account_id; shared profile directories attribute to `account_id`.
                let mut by_profile: Vec<(PathBuf, PathBuf, Vec<String>)> = Vec::new();
                for acc in &eff_accounts {
                    let pdir = agy_profile_dir_for_account(&home, Some(acc));
                    let canon = std::fs::canonicalize(&pdir).unwrap_or_else(|_| pdir.clone());
                    if let Some((_, _, ids)) = by_profile.iter_mut().find(|(_, c, _)| *c == canon) {
                        ids.push(acc.id.clone());
                    } else {
                        by_profile.push((pdir, canon, vec![acc.id.clone()]));
                    }
                }
                for (pdir, _, acc_ids) in by_profile {
                    let target_acc_id = if acc_ids.len() == 1 {
                        acc_ids[0].as_str()
                    } else {
                        account_id.as_str()
                    };
                    let pinned_sid = if target_acc_id == account_id.as_str() {
                        session_id.as_deref()
                    } else {
                        None
                    };
                    let files = discover_agy_coordinator_jsonl_files_in(
                        &pdir,
                        ws,
                        peer_id,
                        &repo_str,
                        pinned_sid,
                    );
                    for (path, is_subagent) in files {
                        stats.files_scanned += 1;
                        let (n, toks) = tail_agy_jsonl(
                            conn,
                            peer_id,
                            target_acc_id,
                            &path,
                            is_subagent,
                            &scrub,
                        )?;
                        stats.deltas_recorded += n;
                        stats.total_new_tokens += toks;
                    }
                }
            }
            "grok" => {
                let eff_accounts = peer_cfg.effective_accounts();
                let mut by_home: Vec<(PathBuf, PathBuf, Vec<String>)> = Vec::new();
                for acc in &eff_accounts {
                    let gdir = grok_profile_dir_for_account(&home, peer_cfg, Some(acc));
                    let canon = std::fs::canonicalize(&gdir).unwrap_or_else(|_| gdir.clone());
                    if let Some((_, _, ids)) = by_home.iter_mut().find(|(_, c, _)| *c == canon) {
                        ids.push(acc.id.clone());
                    } else {
                        by_home.push((gdir, canon, vec![acc.id.clone()]));
                    }
                }
                for (gdir, _, acc_ids) in by_home {
                    let target_acc_id = if acc_ids.len() == 1 {
                        acc_ids[0].as_str()
                    } else {
                        account_id.as_str()
                    };
                    let pinned_sid = if target_acc_id == account_id.as_str() {
                        session_id.as_deref()
                    } else {
                        None
                    };
                    for (sid, sdir, is_sub) in
                        discover_grok_coordinator_sessions_in(&gdir, ws, peer_id, pinned_sid)
                    {
                        let usage_path = sdir.join("usage.json");
                        if usage_path.is_file() {
                            stats.files_scanned += 1;
                            let (n, toks) = tail_grok_usage_json(
                                conn,
                                peer_id,
                                target_acc_id,
                                &sid,
                                &usage_path,
                                is_sub,
                            )?;
                            stats.deltas_recorded += n;
                            stats.total_new_tokens += toks;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    Ok(stats)
}

pub(crate) fn encode_claude_project_dir(p: &Path) -> String {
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
    let now = Utc::now();
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(7 * 86400))
        .unwrap_or(std::time::UNIX_EPOCH);
    // Include UTC+1 day through UTC-7 days so local-timezone date directories ahead of UTC
    // (e.g. Asia/Taipei 00:00–08:00 local where local date is tomorrow in UTC) are always scanned.
    let recent_dirs: std::collections::HashSet<(String, String, String)> = (-1..=7)
        .map(|days_ago| {
            let day = now - ChronoDuration::days(days_ago);
            (
                format!("{:04}", day.year()),
                format!("{:02}", day.month()),
                format!("{:02}", day.day()),
            )
        })
        .collect();

    let mut out = Vec::new();
    let Ok(years) = std::fs::read_dir(&sessions_root) else {
        return out;
    };
    for y_entry in years.flatten() {
        let y_path = y_entry.path();
        if !y_path.is_dir() {
            continue;
        }
        let y_name = y_entry.file_name().to_string_lossy().to_string();
        let Ok(months) = std::fs::read_dir(&y_path) else {
            continue;
        };
        for m_entry in months.flatten() {
            let m_path = m_entry.path();
            if !m_path.is_dir() {
                continue;
            }
            let m_name = m_entry.file_name().to_string_lossy().to_string();
            let Ok(days) = std::fs::read_dir(&m_path) else {
                continue;
            };
            for d_entry in days.flatten() {
                let d_path = d_entry.path();
                if !d_path.is_dir() {
                    continue;
                }
                let d_name = d_entry.file_name().to_string_lossy().to_string();
                let in_recent_window =
                    recent_dirs.contains(&(y_name.clone(), m_name.clone(), d_name));
                let Ok(files) = std::fs::read_dir(&d_path) else {
                    continue;
                };
                for entry in files.flatten() {
                    let p = entry.path();
                    if !p.is_file() || p.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                        continue;
                    }
                    let name = entry.file_name().to_string_lossy().to_string();
                    let sid_match = session_id.map(|sid| name.contains(sid)).unwrap_or(false);
                    if !in_recent_window && !sid_match {
                        // Also keep long-lived resumed sessions created >7 days ago when still
                        // written within the last 7 days (e.g. a persistent coordinator thread).
                        let recent_mtime = entry
                            .metadata()
                            .ok()
                            .and_then(|m| m.modified().ok())
                            .map(|mt| mt >= cutoff)
                            .unwrap_or(false);
                        if !recent_mtime {
                            continue;
                        }
                    }
                    if sid_match || codex_file_matches_repo(&p, repo_str) {
                        out.push(p);
                    }
                }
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

fn expand_path_with_home(raw: &str, home: &Path) -> PathBuf {
    let home_str = home.display().to_string();
    if let Some(rest) = raw.strip_prefix("~/") {
        home.join(rest)
    } else if raw == "~" {
        home.to_path_buf()
    } else {
        PathBuf::from(raw.replace("$HOME", &home_str).replace("${HOME}", &home_str))
    }
}

/// Resolve the Antigravity CLI profile directory (containing `brain/`, `cache/`, and
/// `conversation_summaries.db`) for a specific account configuration.
pub(crate) fn agy_profile_dir_for_account(
    home: &Path,
    acc: Option<&crate::config::AccountConfig>,
) -> PathBuf {
    if let Some(acc) = acc {
        if let Some(ref pdir) = acc.profile_dir {
            let trimmed = pdir.trim();
            if !trimmed.is_empty() {
                return expand_path_with_home(trimmed, home);
            }
        }
        if let Some(acc_home) = acc.env.get("HOME") {
            let trimmed = acc_home.trim();
            if !trimmed.is_empty() {
                return expand_path_with_home(trimmed, home)
                    .join(".gemini")
                    .join("antigravity-cli");
            }
        }
    }
    home.join(".gemini").join("antigravity-cli")
}

/// Returns true when two `agy` account configurations resolve to distinct Antigravity profile
/// directories (e.g. primary `agy` vs secondary `agy2` with separate conversation databases).
#[allow(dead_code)]
pub(crate) fn accounts_use_separate_agy_profiles(
    home: &Path,
    a: Option<&crate::config::AccountConfig>,
    b: Option<&crate::config::AccountConfig>,
) -> bool {
    let pa = agy_profile_dir_for_account(home, a);
    let pb = agy_profile_dir_for_account(home, b);
    let ca = std::fs::canonicalize(&pa).unwrap_or(pa);
    let cb = std::fs::canonicalize(&pb).unwrap_or(pb);
    ca != cb
}

#[cfg(test)]
fn agy_transcript_path(home: &Path, conv_id: &str) -> PathBuf {
    agy_transcript_path_in(&home.join(".gemini").join("antigravity-cli"), conv_id)
}

pub(crate) fn agy_transcript_path_in(profile_dir: &Path, conv_id: &str) -> PathBuf {
    profile_dir
        .join("brain")
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl")
}

/// Look up agy's live `--continue` root conversation ID for `ws.peers_dir/<peer_id>/main`
/// from `<profile_dir>/cache/last_conversations.json` (only if its transcript exists).
pub(crate) fn resolve_agy_live_root_session_id_in(
    profile_dir: &Path,
    ws: &Workspace,
    peer_id: &str,
) -> Option<String> {
    let peer_main = ws.peers_dir.join(peer_id).join("main");
    let mut keys = vec![peer_main.display().to_string()];
    if let Ok(canon) = std::fs::canonicalize(&peer_main) {
        let s = canon.display().to_string();
        if !keys.contains(&s) {
            keys.push(s);
        }
    }
    let last_conv_path = profile_dir.join("cache").join("last_conversations.json");
    if let Ok(raw) = std::fs::read_to_string(&last_conv_path) {
        if let Ok(serde_json::Value::Object(map)) = serde_json::from_str(&raw) {
            for k in &keys {
                if let Some(sid) = map.get(k).and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) {
                    if agy_transcript_path_in(profile_dir, sid).is_file() {
                        return Some(sid.to_string());
                    }
                }
            }
        }
    }
    None
}

/// Best-effort read-only lookup of agy conversation parent links and nesting depth from
/// `<profile_dir>/conversation_summaries.db`. Returns `None` if the DB is absent.
fn load_agy_conversation_graph_in(
    profile_dir: &Path,
) -> Option<std::collections::HashMap<String, (String, i64, String)>> {
    let db_path = profile_dir.join("conversation_summaries.db");
    if !db_path.is_file() {
        return None;
    }
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(200));
    let mut stmt = conn
        .prepare(
            "SELECT conversation_id, COALESCE(parent_conversation_id, ''), COALESCE(nesting_depth, 0), COALESCE(workspace_uris, '')
             FROM conversation_summaries",
        )
        .ok()?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .ok()?;
    let mut map = std::collections::HashMap::new();
    for row in rows.flatten() {
        map.insert(row.0, (row.1, row.2, row.3));
    }
    Some(map)
}

fn agy_is_descendant_of(
    conv_id: &str,
    root_id: &str,
    graph: &std::collections::HashMap<String, (String, i64, String)>,
) -> bool {
    let mut cur = conv_id;
    for _ in 0..8 {
        let Some((parent, _, _)) = graph.get(cur) else {
            return false;
        };
        if parent.is_empty() {
            return false;
        }
        if parent == root_id {
            return true;
        }
        cur = parent.as_str();
    }
    false
}

/// Coordinator-scoped agy JSONL discovery inside one Antigravity profile directory: resolves the
/// live root coordinator session from `last_conversations.json` (falling back to a valid
/// `session_id` or `conversation_summaries.db`), marks it `is_subagent = false` (`"main"`), marks
/// its descendants `is_subagent = true`, and prevents unrelated personal root sessions from leaking.
pub(crate) fn discover_agy_coordinator_jsonl_files_in(
    profile_dir: &Path,
    ws: &Workspace,
    peer_id: &str,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let graph = load_agy_conversation_graph_in(profile_dir);
    let live_root = resolve_agy_live_root_session_id_in(profile_dir, ws, peer_id);
    let pinned_valid = session_id
        .filter(|s| agy_transcript_path_in(profile_dir, s).is_file())
        .map(str::to_string);
    let peer_dir_str = ws.peers_dir.join(peer_id).display().to_string();
    let graph_root = graph.as_ref().and_then(|g| {
        g.iter()
            .filter(|(cid, (parent, depth, uris))| {
                *depth == 0
                    && parent.is_empty()
                    && (uris.contains(&peer_dir_str) || uris.contains(&format!("peers/{peer_id}")))
                    && agy_transcript_path_in(profile_dir, cid).is_file()
            })
            .max_by_key(|(cid, _)| {
                std::fs::metadata(agy_transcript_path_in(profile_dir, cid))
                    .and_then(|m| m.modified())
                    .ok()
            })
            .map(|(cid, _)| cid.clone())
    });
    let effective_main = live_root
        .or(pinned_valid)
        .or(graph_root)
        .or_else(|| session_id.map(str::to_string));

    discover_agy_jsonl_files_in(profile_dir, repo_str, effective_main.as_deref(), graph.as_ref())
}

/// Coordinator-scoped agy JSONL discovery across all configured account profile directories for
/// `peer_id` (deduplicated by canonical path), so multi-account `agy`/`agy2` sessions all surface
/// in the Session Reader.
pub(crate) fn discover_all_agy_coordinator_jsonl_files(
    home: &Path,
    ws: &Workspace,
    peer_id: &str,
    peer_cfg: &crate::config::PeerConfig,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let mut seen_profiles: Vec<PathBuf> = Vec::new();
    let mut seen_files: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut out: Vec<(PathBuf, bool)> = Vec::new();
    for acc in peer_cfg.effective_accounts() {
        let pdir = agy_profile_dir_for_account(home, Some(&acc));
        let canon_dir = std::fs::canonicalize(&pdir).unwrap_or_else(|_| pdir.clone());
        if seen_profiles.contains(&canon_dir) {
            continue;
        }
        seen_profiles.push(canon_dir);
        for (path, is_sub) in
            discover_agy_coordinator_jsonl_files_in(&pdir, ws, peer_id, repo_str, session_id)
        {
            let canon_file = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
            if seen_files.insert(canon_file) {
                out.push((path, is_sub));
            }
        }
    }
    out.sort();
    out
}

#[cfg(test)]
pub(crate) fn discover_agy_coordinator_jsonl_files(
    home: &Path,
    ws: &Workspace,
    peer_id: &str,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let profile_dir = home.join(".gemini").join("antigravity-cli");
    discover_agy_coordinator_jsonl_files_in(&profile_dir, ws, peer_id, repo_str, session_id)
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn discover_agy_jsonl_files(
    home: &Path,
    repo_str: &str,
    session_id: Option<&str>,
) -> Vec<(PathBuf, bool)> {
    let profile_dir = home.join(".gemini").join("antigravity-cli");
    discover_agy_jsonl_files_in(&profile_dir, repo_str, session_id, None)
}

fn discover_agy_jsonl_files_in(
    profile_dir: &Path,
    repo_str: &str,
    session_id: Option<&str>,
    graph: Option<&std::collections::HashMap<String, (String, i64, String)>>,
) -> Vec<(PathBuf, bool)> {
    let brain_root = profile_dir.join("brain");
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
        if is_pinned {
            out.push((transcript, false));
            continue;
        }
        if let (Some(root_id), Some(g)) = (session_id, graph) {
            if let Some((_, depth, _)) = g.get(&conv_name) {
                if agy_is_descendant_of(&conv_name, root_id, g) {
                    out.push((transcript, true));
                } else if *depth == 0 {
                    // Unrelated top-level personal conversation (not this coordinator): skip.
                }
                continue;
            }
        }
        if agy_file_matches_repo(&transcript, repo_str) {
            let is_subagent = session_id.is_some();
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
    let canon = canonical_cursor_path(path);
    let canon_key = canon.display().to_string();
    let raw_key = path.display().to_string();
    let canon_row: Option<(i64, i64)> = conn
        .query_row(
            "SELECT byte_offset, last_total_tokens FROM token_cursors WHERE file_path = ?1",
            params![canon_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let raw_row: Option<(i64, i64)> = if raw_key != canon_key {
        conn.query_row(
            "SELECT byte_offset, last_total_tokens FROM token_cursors WHERE file_path = ?1",
            params![raw_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
    } else {
        None
    };
    Ok(match (canon_row, raw_row) {
        (Some((o1, t1)), Some((o2, t2))) => (o1.max(o2).max(0) as u64, t1.max(t2)),
        (Some((o, t)), None) | (None, Some((o, t))) => (o.max(0) as u64, t),
        (None, None) => (0, 0),
    })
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
    let canon = canonical_cursor_path(path);
    let canon_key = canon.display().to_string();
    let raw_key = path.display().to_string();
    conn.execute(
        "INSERT INTO token_cursors (file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(file_path) DO UPDATE SET
           byte_offset = MAX(byte_offset, excluded.byte_offset),
           last_total_tokens = MAX(last_total_tokens, excluded.last_total_tokens),
           updated_at = excluded.updated_at",
        params![
            canon_key,
            peer_id,
            account_id,
            cli,
            byte_offset as i64,
            last_total,
            now_iso(),
        ],
    )?;
    if raw_key != canon_key {
        conn.execute("DELETE FROM token_cursors WHERE file_path = ?1", params![raw_key])?;
    }
    Ok(())
}

pub fn tail_claude_jsonl(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    path: &Path,
    is_subagent: bool,
    scrub: &dyn Fn(&str) -> String,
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
                    .map(|s| truncate_brief(s, 16384, scrub))
            } else {
                None
            };
            let name_hint = brief_opt
                .as_deref()
                .map(|b| first_line_title(b, 64, scrub))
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
                        .map(|s| truncate_brief(s, 16384, scrub));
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
                                .map(|s| truncate_brief(s, 16384, scrub));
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
    scrub: &dyn Fn(&str) -> String,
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
    let self_thread_uuid = codex_thread_uuid_from_stem(&session_id).map(str::to_string);
    let child_sub: Option<(String, String)> = self_thread_uuid.as_deref().and_then(|uuid| {
        let sub_id = format!("codex:{uuid}");
        conn.query_row(
            "SELECT started_at, name FROM subagents WHERE id = ?1",
            params![sub_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .ok()
        // Never let a legacy bogus `name='root'` row misclassify the root coordinator rollout.
        .filter(|(_, name)| has_fork_header || name != "root")
        .map(|(started_at, _)| (sub_id, started_at))
    });
    let is_child_rollout = has_fork_header || child_sub.is_some();
    // On an initial scan from byte 0 of a real forked child rollout, skip all forked parent
    // history lines until the child receives its own `agent_message` (`NEW_TASK`).
    let mut in_child_own_turn = !has_fork_header || offset > 0;

    let mut deltas = 0usize;
    let mut total_new = 0i64;
    let mut rl_updated = 0usize;
    let mut latest_rl: Option<ParsedUsage> = None;
    let mut current_model = String::from("codex");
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
            && !line.contains("\"turn_context\"")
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
        if v.get("type").and_then(|x| x.as_str()) == Some("turn_context") {
            if let Some(m) = payload
                .get("model")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                current_model = m.to_string();
            }
            continue;
        }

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
                // Codex emits `SubAgentActivity` with `agent_path = "/root"` when a child thread
                // interacts with the root coordinator. Never record the root coordinator as a subagent.
                if agent_path.trim() == "/root"
                    || (!has_fork_header && self_thread_uuid.as_deref() == Some(thread_id))
                {
                    continue;
                }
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
                                     SET status = CASE WHEN ?2 >= last_seen_at OR status = 'running' THEN ?1 ELSE status END,
                                         last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END,
                                         ended_at = CASE WHEN ended_at IS NULL OR ?2 > ended_at THEN ?2 ELSE ended_at END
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
                            // Codex reuses completed subagent threads via `followup_task` / `send_message`.
                            // When an interaction arrives strictly after the prior completion, mark the
                            // subagent `running` again (clearing `ended_at`) so concurrency and repeat
                            // completion wakeups stay accurate.
                            let updated = conn
                                .execute(
                                    "UPDATE subagents
                                     SET status = CASE WHEN ?1 > COALESCE(ended_at, '') THEN 'running' ELSE status END,
                                         ended_at = CASE WHEN ?1 > COALESCE(ended_at, '') THEN NULL ELSE ended_at END,
                                         last_seen_at = CASE WHEN ?1 > last_seen_at THEN ?1 ELSE last_seen_at END
                                     WHERE id = ?2",
                                    params![ts, canonical_id],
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
                                    "running",
                                    &ts,
                                    0,
                                    Some(&path.display().to_string()),
                                );
                            }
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
                .map(|s| truncate_brief(s, 16384, scrub));
            let name = args_v
                .get("task_name")
                .or_else(|| args_v.get("nickname"))
                .or_else(|| args_v.get("name"))
                .and_then(|x| x.as_str())
                .map(|s| s.trim_start_matches("/root/").trim_start_matches('/').to_string())
                .filter(|s| !s.is_empty() && !is_opaque_encrypted_blob(s))
                .or_else(|| plain_prompt.as_deref().map(|b| first_line_title(b, 56, scrub)))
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
                            let summary = truncate_brief(&format!("[worker] {trimmed}"), 4096, scrub);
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
                        let is_sub_i = if is_child_rollout { 1 } else { 0 };
                        conn.execute(
                            "INSERT INTO token_deltas
                                (peer_id, account_id, model, session_id, is_subagent,
                                 input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                            params![peer_id, account_id, current_model.as_str(), session_id, is_sub_i, inp, cr, cw, out, think, ts],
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
    scrub: &dyn Fn(&str) -> String,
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
                        .map(|s| truncate_brief(s, 16384, scrub));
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
        // Attribute child transcript tokens, actual executed model, & live heartbeat back onto `agy:<child_uuid>`
        if !session_id.is_empty() {
            let child_key = format!("agy:{session_id}");
            let _ = conn.execute(
                "UPDATE subagents
                 SET total_tokens = total_tokens + ?1,
                     last_seen_at = CASE WHEN ?2 > last_seen_at THEN ?2 ELSE last_seen_at END,
                     model = CASE WHEN ?3 NOT IN ('', 'agy') THEN ?3 ELSE model END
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
    // A tall window can end with many blank rows. Only those are ignored.
    let lines: Vec<&str> = plain_pane.trim_end().lines().collect();
    let tail_start = lines.len().saturating_sub(35);
    let tail = &lines[tail_start..];
    let has_agy_footer = tail
        .iter()
        .any(|l| {
            l.contains("? for shortcuts")
                || l.contains("subagent")
                || l.contains("/agents")
                || l.contains("● Agent(")
        });
    if !has_agy_footer {
        return Ok(());
    }

    static AGENT_LINE_RE: OnceLock<Regex> = OnceLock::new();
    let re = AGENT_LINE_RE.get_or_init(|| {
        Regex::new(
            r"●\s*Agent\(([^:()]+):\s*(.+?)\)(?:\s*·\s*(Gemini\s+[^\s·]+(?:\s+[^\s·]+)?))?(?:\s{2,}|\s*·\s*|$)",
        )
        .unwrap()
    });
    static SUB_COUNT_RE: OnceLock<Regex> = OnceLock::new();
    let cnt_re = SUB_COUNT_RE.get_or_init(|| Regex::new(r"(\d+)\s+subagent(?:\(s\)|s?)\b").unwrap());

    let mut active_roles: Vec<(String, String, Option<String>)> = Vec::new();
    let mut footer_count: Option<usize> = None;
    for l in tail {
        if let Some(c) = re.captures(l) {
            let t = c[1].trim().to_string();
            let role = c[2].trim().to_string();
            let pane_model = c.get(3).map(|m| m.as_str().trim().to_string()).filter(|s| !s.is_empty());
            if !role.is_empty() && !active_roles.iter().any(|(_, r, _)| r.eq_ignore_ascii_case(&role)) {
                active_roles.push((t, role, pane_model));
            }
        }
        if let Some(c) = cnt_re.captures(l) {
            footer_count = c[1].parse::<usize>().ok();
        }
    }

    let now = now_iso();
    let mut matched_ids: Vec<String> = Vec::new();

    for (agent_type, role_name, pane_model) in &active_roles {
        let lower_role = role_name.to_ascii_lowercase();
        let trimmed_prefix = if lower_role.ends_with("...") || lower_role.ends_with('…') {
            let p = lower_role.trim_end_matches(['.', '…']).trim_end();
            if p.chars().count() >= 8 { p } else { "" }
        } else {
            ""
        };
        // Prefer canonical transcript rows (`agy:<uuid>`) over synthetic `agy:pane:...` rows, and
        // match 80-column ellipsis-truncated footer roles by exact prefix so live subagents keep
        // their true transcript model & token totals instead of spawning mis-labeled pane rows.
        let mut qstmt = conn.prepare(
            "SELECT id FROM subagents
             WHERE peer_id = ?1
               AND (
                 LOWER(TRIM(name, '\"')) = ?2
                 OR (?3 != '' AND SUBSTR(LOWER(TRIM(name, '\"')), 1, LENGTH(?3)) = ?3)
               )
             ORDER BY CASE WHEN id LIKE 'agy:pane:%' THEN 1 ELSE 0 END ASC,
                      started_at DESC
             LIMIT 8",
        )?;
        let existing_id: Option<String> = qstmt
            .query_map(params![peer_id, lower_role, trimmed_prefix], |r| r.get::<_, String>(0))?
            .filter_map(|r| r.ok())
            .find(|id| !matched_ids.contains(id));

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
            let fallback_model = pane_model.as_deref().unwrap_or("unknown");
            let _ = upsert_subagent(
                conn,
                &id,
                peer_id,
                "live-pane",
                role_name,
                agent_type,
                fallback_model,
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

/// Discover Grok 2.x `[unified]` coordinator & child sessions under `<grok_home>/agent-host/sessions/<uuid>/`.
/// Strictly scoped to `ws.peers_dir.join(peer_id)` (worktrees) or an explicitly pinned `session_id`
/// so unrelated personal Grok sessions never leak into PeerSwarm token/session telemetry.
/// Returns `(session_id, session_dir, is_subagent)` sorted newest-first.
pub(crate) fn discover_grok_coordinator_sessions_in(
    grok_home: &Path,
    ws: &Workspace,
    peer_id: &str,
    pinned_sid: Option<&str>,
) -> Vec<(String, PathBuf, bool)> {
    let sessions_root = grok_home.join("agent-host").join("sessions");
    let Ok(entries) = std::fs::read_dir(&sessions_root) else {
        return Vec::new();
    };
    let peer_root = ws.peers_dir.join(peer_id);
    let mut allowed_prefixes: Vec<String> = vec![peer_root.display().to_string()];
    if let Ok(canon) = std::fs::canonicalize(&peer_root) {
        let s = canon.display().to_string();
        if !allowed_prefixes.contains(&s) {
            allowed_prefixes.push(s);
        }
    }
    let matches_peer_workspace = |wp: &str| -> bool {
        let wp_norm = wp.trim_end_matches('/');
        allowed_prefixes.iter().any(|pref| {
            let p = pref.trim_end_matches('/');
            wp_norm == p || wp_norm.starts_with(&format!("{p}/"))
        })
    };

    let mut found: Vec<(i64, String, PathBuf, bool)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let meta_path = path.join("meta.json");
        let Ok(raw) = std::fs::read_to_string(&meta_path) else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        let sid = v
            .get("sessionId")
            .and_then(|x| x.as_str())
            .map(str::to_string)
            .or_else(|| path.file_name().and_then(|n| n.to_str()).map(str::to_string))
            .unwrap_or_default();
        if sid.is_empty() {
            continue;
        }
        let is_pinned = pinned_sid.is_some_and(|p| p == sid);
        let ws_match = v
            .get("workspacePaths")
            .and_then(|x| x.as_array())
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str())
                    .any(&matches_peer_workspace)
            });
        if !is_pinned && !ws_match {
            continue;
        }
        // Root coordinator sessions have `grok-session-model` / `grok-last-active-at`;
        // child Task subagents only have `meta.json` + `session.sqlite`.
        let is_subagent = !is_pinned
            && !path.join("grok-session-model").exists()
            && !path.join("grok-last-active-at").exists();
        let updated_ms = v
            .get("updatedAtMs")
            .and_then(|x| x.as_i64())
            .or_else(|| v.get("createdAtMs").and_then(|x| x.as_i64()))
            .unwrap_or(0);
        found.push((updated_ms, sid, path, is_subagent));
    }
    found.sort_by(|a, b| b.0.cmp(&a.0));
    found
        .into_iter()
        .map(|(_, sid, path, is_sub)| (sid, path, is_sub))
        .collect()
}

pub(crate) fn discover_all_grok_coordinator_sessions(
    home: &Path,
    ws: &Workspace,
    peer_id: &str,
    peer_cfg: &crate::config::PeerConfig,
    pinned_sid: Option<&str>,
) -> Vec<(String, PathBuf, bool)> {
    let mut seen_homes = std::collections::HashSet::new();
    let mut seen_dirs = std::collections::HashSet::new();
    let mut out = Vec::new();
    for acc in peer_cfg.effective_accounts() {
        let gdir = grok_profile_dir_for_account(home, peer_cfg, Some(&acc));
        let canon = std::fs::canonicalize(&gdir).unwrap_or_else(|_| gdir.clone());
        if !seen_homes.insert(canon) {
            continue;
        }
        for (sid, sdir, is_sub) in
            discover_grok_coordinator_sessions_in(&gdir, ws, peer_id, pinned_sid)
        {
            let sc = std::fs::canonicalize(&sdir).unwrap_or_else(|_| sdir.clone());
            if seen_dirs.insert(sc) {
                out.push((sid, sdir, is_sub));
            }
        }
    }
    out
}

pub(crate) fn resolve_grok_live_root_session_id_in(
    grok_home: &Path,
    ws: &Workspace,
    peer_id: &str,
) -> Option<String> {
    let sessions = discover_grok_coordinator_sessions_in(grok_home, ws, peer_id, None);
    sessions
        .iter()
        .find(|(_, _, is_sub)| !*is_sub)
        .or_else(|| sessions.first())
        .map(|(sid, _, _)| sid.clone())
}

/// Incrementally ingest per-turn token usage from a Grok `usage.json` file into `token_deltas`.
/// Uses `token_cursors.byte_offset` to track the highest ingested `turnNumber` (monotonic per session).
pub fn tail_grok_usage_json(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    session_id: &str,
    path: &Path,
    is_subagent: bool,
) -> Result<(usize, i64)> {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Ok((0, 0));
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return Ok((0, 0));
    };
    let (last_turn_u64, last_total) = load_cursor(conn, path)?;
    let last_turn = last_turn_u64 as i64;
    let file_ts = v
        .get("updatedAt")
        .and_then(|x| x.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);

    let mut deltas = 0usize;
    let mut total_new = 0i64;
    let mut max_turn = last_turn;
    let session_total = v
        .get("session")
        .and_then(|s| s.get("totalTokens"))
        .and_then(|x| x.as_i64())
        .unwrap_or(last_total);

    if let Some(turns) = v.get("turns").and_then(|t| t.as_array()) {
        for turn in turns {
            let turn_num = turn
                .get("turnNumber")
                .and_then(|x| x.as_i64())
                .unwrap_or(0);
            if turn_num <= last_turn {
                continue;
            }
            if turn_num > max_turn {
                max_turn = turn_num;
            }
            let ts = turn
                .get("endedAt")
                .and_then(|x| x.as_str())
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| file_ts.clone());

            if let Some(model_map) = turn.get("modelUsage").and_then(|m| m.as_object()) {
                for (model_id, mu) in model_map {
                    let raw_in = mu.get("inputTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                    let cr = mu.get("cachedReadTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                    let cw = mu
                        .get("cacheCreationTokens")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(0);
                    let out = mu.get("outputTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                    let think = mu
                        .get("reasoningTokens")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(0);
                    // In Grok usage.json, inputTokens includes cachedReadTokens and outputTokens
                    // includes reasoningTokens (totalTokens == inputTokens + outputTokens).
                    let inp = raw_in.saturating_sub(cr);
                    let sum = inp + cr + cw + out;
                    if sum <= 0 {
                        continue;
                    }
                    conn.execute(
                        "INSERT INTO token_deltas
                            (peer_id, account_id, model, session_id, is_subagent,
                             input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                        params![
                            peer_id,
                            account_id,
                            model_id,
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
            } else {
                let raw_in = turn.get("inputTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                let cr = turn.get("cachedReadTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                let cw = turn
                    .get("cacheCreationTokens")
                    .and_then(|x| x.as_i64())
                    .unwrap_or(0);
                let out = turn.get("outputTokens").and_then(|x| x.as_i64()).unwrap_or(0);
                let think = turn
                    .get("reasoningTokens")
                    .and_then(|x| x.as_i64())
                    .unwrap_or(0);
                let inp = raw_in.saturating_sub(cr);
                let sum = inp + cr + cw + out;
                if sum > 0 {
                    let model_id = turn
                        .get("primaryModelId")
                        .and_then(|x| x.as_str())
                        .unwrap_or("grok");
                    conn.execute(
                        "INSERT INTO token_deltas
                            (peer_id, account_id, model, session_id, is_subagent,
                             input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                        params![
                            peer_id,
                            account_id,
                            model_id,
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
            }
        }
    }

    if max_turn > last_turn || session_total > last_total {
        save_cursor(
            conn,
            path,
            peer_id,
            account_id,
            "grok",
            max_turn.max(0) as u64,
            session_total.max(last_total),
        )?;
    }
    Ok((deltas, total_new))
}

/// Sync live running Grok subagents from the captured tmux pane (`▾ Subagents N`,
/// `<glyph> Subagent <title>   <Model> <Ns>`, and `◆ Subagent running: “<title>” (<Model>)`).
pub fn sync_grok_pane_subagents(conn: &Connection, peer_id: &str, plain_pane: &str) -> Result<()> {
    let lines: Vec<&str> = plain_pane.trim_end().lines().collect();
    let tail_start = lines.len().saturating_sub(35);
    let tail = &lines[tail_start..];
    let has_grok_ui = tail.iter().any(|l| {
        l.contains("Shift+Tab:mode")
            || l.contains("Ctrl+x:shortcuts")
            || l.contains("Grok Build")
            || l.contains("[unified]")
    });
    if !has_grok_ui {
        return Ok(());
    }

    static SUB_HEADER_RE: OnceLock<Regex> = OnceLock::new();
    let header_re = SUB_HEADER_RE.get_or_init(|| Regex::new(r"[▾▸]\s*Subagents\s+(\d+)\b").unwrap());
    static SUB_ROW_RE: OnceLock<Regex> = OnceLock::new();
    let row_re = SUB_ROW_RE.get_or_init(|| {
        Regex::new(r"^\s*\S+\s+Subagent\s+(.+?)\s+(?:\d+h)?(?:\d+m)?\d+s\s*$").unwrap()
    });
    static SUB_MODEL_TAIL_RE: OnceLock<Regex> = OnceLock::new();
    let model_tail_re = SUB_MODEL_TAIL_RE.get_or_init(|| {
        Regex::new(r"\s+((?:Gemini|Grok|Claude|GPT-[A-Za-z0-9.-]+|Composer|DeepSeek|Kimi|GLM|Muse)\b.*)$")
            .unwrap()
    });
    static SUB_RUNNING_RE: OnceLock<Regex> = OnceLock::new();
    let running_re = SUB_RUNNING_RE.get_or_init(|| {
        Regex::new(r#"◆\s*Subagent running:\s*[“"]([^”"]+)[”"](?:\s*·[^(\r\n]*)?\s*\(([^)]+)\)"#).unwrap()
    });

    let mut header_count: Option<usize> = None;
    let mut active_rows: Vec<(String, String)> = Vec::new();
    for l in tail {
        if let Some(c) = header_re.captures(l) {
            header_count = c[1].parse::<usize>().ok();
        }
        if let Some(c) = row_re.captures(l) {
            let body = c[1].trim();
            let (title, model) = if let Some(mc) = model_tail_re.captures(body) {
                let m = mc.get(1).unwrap();
                let t = body[..mc.get(0).unwrap().start()].trim().to_string();
                (t, m.as_str().trim().to_string())
            } else if let Some((t, m)) = body.rsplit_once("  ") {
                (t.trim().to_string(), m.trim().to_string())
            } else {
                (body.to_string(), String::new())
            };
            if !title.is_empty() && !active_rows.iter().any(|(t, _)| t.eq_ignore_ascii_case(&title)) {
                active_rows.push((title, model));
            }
        }
    }
    if active_rows.is_empty() {
        for l in tail {
            if let Some(c) = running_re.captures(l) {
                let title = c[1].trim().to_string();
                let model = c[2].trim().to_string();
                if !title.is_empty() && !active_rows.iter().any(|(t, _)| t.eq_ignore_ascii_case(&title)) {
                    active_rows.push((title, model));
                }
            }
        }
    }

    let now = now_iso();
    let mut matched_ids: Vec<String> = Vec::new();
    for (title, model) in &active_rows {
        let lower_title = title.to_ascii_lowercase();
        let trimmed_prefix = if lower_title.ends_with("...") || lower_title.ends_with('…') {
            let p = lower_title.trim_end_matches(['.', '…']).trim_end();
            if p.chars().count() >= 10 { p } else { "" }
        } else {
            ""
        };
        // Match existing running `grok:pane:*` row by exact name or 80-col truncated prefix so
        // growing elapsed-time width (`9m59s` -> `10m00s`) updates in place instead of duplicating.
        let mut qstmt = conn.prepare(
            "SELECT id FROM subagents
             WHERE peer_id = ?1
               AND status = 'running'
               AND (
                 LOWER(name) = ?2
                 OR (?3 != '' AND SUBSTR(LOWER(name), 1, LENGTH(?3)) = ?3)
                 OR (LENGTH(RTRIM(LOWER(name), '.… ')) >= 10
                     AND SUBSTR(?2, 1, LENGTH(RTRIM(LOWER(name), '.… '))) = RTRIM(LOWER(name), '.… '))
               )
             ORDER BY started_at DESC
             LIMIT 8",
        )?;
        let existing_id: Option<String> = qstmt
            .query_map(params![peer_id, lower_title, trimmed_prefix], |r| {
                r.get::<_, String>(0)
            })?
            .filter_map(|r| r.ok())
            .find(|id| !matched_ids.contains(id));

        if let Some(id) = existing_id {
            let _ = conn.execute(
                "UPDATE subagents
                 SET status = 'running',
                     last_seen_at = ?1,
                     ended_at = NULL,
                     name = ?2,
                     model = CASE WHEN ?3 != '' THEN ?3 ELSE model END
                 WHERE id = ?4",
                params![now, title, model, id],
            );
            matched_ids.push(id);
        } else {
            let slug: String = lower_title
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let id = format!("grok:pane:{}", slug.trim_matches('-'));
            let _ = upsert_subagent(
                conn,
                &id,
                peer_id,
                "live-pane",
                title,
                "subagent",
                if model.is_empty() { "unknown" } else { model.as_str() },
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

    let collapsed = active_rows.is_empty() && header_count.unwrap_or(0) > 0;
    if !collapsed {
        let grace_cutoff = (Utc::now() - ChronoDuration::seconds(30))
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
    /// #676: `ok`, `degraded` or `missing`, from how often the host's GPU samples arrive. Absent when not checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telemetry_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telemetry_cadence: Option<crate::telemetry_cadence::CadenceView>,
    /// #677: `ok` or `degraded`, from the host health probe (`[[remote_hosts]] health_probe`). Absent when not probed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_health_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_health: Option<crate::host_health::HealthView>,
}

pub(crate) fn expand_tilde(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(raw)
}

pub(crate) fn alias_host(ws: &Workspace, raw_host: &str) -> String {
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
    sample_local_gpus_for_host(conn, &alias_host(ws, "local"))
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
                        telemetry_status: None,
                        telemetry_cadence: None,
                        host_health_status: None,
                        host_health: None,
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
                    telemetry_status: None,
                    telemetry_cadence: None,
                    host_health_status: None,
                    host_health: None,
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

/// Zero-token GPU-idle watchdog: sends a GPU-priority scheduling poke once per cooldown window
/// when primary compute GPUs sit below `idle_util_threshold_pct` with no held non-CPU hardware
/// locks or GPU-locked durable jobs for >= `idle_alert_mins` while open work items exist.
/// Routes to the peer with the largest pacing surplus (falling back to `master` when pacing is
/// unknown or balanced).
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

    // Only non-CPU hardware locks or GPU-locked durable jobs suppress GPU-idle alerts.
    // CPU-only `build`, `cpu-gate`, and `maxq-build` jobs must NOT mask idle GPUs!
    let (held_hw, running_gpu_jobs) = crate::schedule::count_active_gpu_or_hw_work(conn);
    if held_hw > 0 || running_gpu_jobs > 0 {
        let _ = delete_meta(conn, "gpu_idle_since");
        return Ok(false);
    }

    let gpus = latest_gpus_for_workspace(ws, conn)?;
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

    // Respect GPU cooldown, unread-poke dedupe, and shared settle window.
    if crate::schedule::has_unread_scheduling_poke(conn) {
        return Ok(false);
    }
    if let Some(last_dt) = get_meta(conn, "gpu_idle_last_alert")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
    {
        if (now - last_dt).num_minutes() < cfg.idle_alert_cooldown_mins as i64 {
            return Ok(false);
        }
    }
    let cross_cooldown = if ws.config.budget.pacing_poke_cooldown_mins > 0 {
        cfg.idle_alert_cooldown_mins
            .min(ws.config.budget.pacing_poke_cooldown_mins)
    } else {
        0
    };
    if crate::schedule::recent_poke_cooldown_active(conn, now, cross_cooldown) {
        return Ok(false);
    }

    let plan = crate::schedule::build_scheduling_poke_plan_cached_at(
        ws,
        conn,
        crate::schedule::SchedulingPokeKind::GpuIdle,
        now,
        Some(idle_mins),
    )?;
    crate::schedule::dispatch_scheduling_poke(ws, conn, &plan, now)
}

pub fn sample_local_gpus(conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    sample_local_gpus_for_host(conn, "local")
}

pub fn sample_local_gpus_for_host(conn: &Connection, host: &str) -> Result<Vec<GpuSnapshotRecord>> {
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
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![host, idx, name, util, mem_used, mem_total, temp, power, now],
        )?;
        let id = conn.last_insert_rowid();
        records.push(GpuSnapshotRecord {
            id,
            host: host.to_string(),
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

/// Latest GPU snapshot per canonical `(alias_host(host), gpu_index)`, deduplicating any legacy
/// unaliased rows (e.g. a fallback `'local'` sample alongside aliased `'raptor'` samples) by
/// keeping the newest `id`.
pub fn latest_gpus_for_workspace(ws: &Workspace, conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    let mut by_device: std::collections::BTreeMap<(String, i64), GpuSnapshotRecord> =
        std::collections::BTreeMap::new();
    for mut rec in latest_gpus(conn)? {
        rec.host = alias_host(ws, &rec.host);
        let key = (rec.host.clone(), rec.gpu_index);
        let replace = by_device
            .get(&key)
            .map(|prev| rec.id > prev.id)
            .unwrap_or(true);
        if replace {
            by_device.insert(key, rec);
        }
    }
    Ok(by_device.into_values().collect())
}

/// The newest row of every GPU device. Inside `peerswarm serve` this is incremental (see [`GpuLatestMemo`]); the result
/// is the same as the full `GROUP BY` scan, which CLI commands still run.
pub fn latest_gpus(conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
    if !crate::serve_cache::enabled() {
        return latest_gpus_full(conn);
    }
    static MEMO: std::sync::Mutex<Option<GpuLatestMemo>> = std::sync::Mutex::new(None);
    let mut memo = MEMO.lock().unwrap_or_else(|e| e.into_inner());
    latest_gpus_incremental(conn, &mut memo)
}

fn latest_gpus_full(conn: &Connection) -> Result<Vec<GpuSnapshotRecord>> {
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

const GPU_ROW_COLS: &str =
    "id, host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at";

fn map_gpu_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<GpuSnapshotRecord> {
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
}

/// What [`latest_gpus_incremental`] keeps between calls (#528, SQLite audit finding 2): the newest row id of each
/// `(host, gpu_index)` among the rows with `id <= through`. `gpu_snapshots` rows are only inserted (AUTOINCREMENT ids)
/// and pruned by age, never updated, so a later call only has to read the rows after `through`. If a remembered row
/// is gone (pruned), the memo is rebuilt with one full scan.
#[derive(Debug, Default)]
pub struct GpuLatestMemo {
    db: String,
    through: i64,
    max_ids: BTreeMap<(String, i64), i64>,
}

fn gpu_max_ids(conn: &Connection, after: i64, through: i64, into: &mut BTreeMap<(String, i64), i64>) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT host, gpu_index, MAX(id) FROM gpu_snapshots WHERE id > ?1 AND id <= ?2 GROUP BY host, gpu_index",
    )?;
    let rows = stmt.query_map(params![after, through], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
    })?;
    for r in rows {
        let (host, idx, id) = r?;
        let slot = into.entry((host, idx)).or_insert(id);
        if id > *slot {
            *slot = id;
        }
    }
    Ok(())
}

/// The same rows, in the same order, as `latest_gpus_full`, reading only the rows added since the last call.
pub fn latest_gpus_incremental(conn: &Connection, memo: &mut Option<GpuLatestMemo>) -> Result<Vec<GpuSnapshotRecord>> {
    let db = conn.path().unwrap_or("").to_string();
    let max: i64 = conn.query_row("SELECT COALESCE(MAX(id), 0) FROM gpu_snapshots", [], |r| r.get(0))?;
    for attempt in 0..2 {
        let reuse = attempt == 0
            && !db.is_empty()
            && memo.as_ref().is_some_and(|m| m.db == db && m.through <= max);
        if reuse {
            let m = memo.as_mut().expect("checked above");
            if max > m.through {
                gpu_max_ids(conn, m.through, max, &mut m.max_ids)?;
                m.through = max;
            }
        } else {
            let mut max_ids = BTreeMap::new();
            gpu_max_ids(conn, i64::MIN, max, &mut max_ids)?;
            *memo = Some(GpuLatestMemo { db: db.clone(), through: max, max_ids });
        }
        let m = memo.as_ref().expect("set above");
        if m.max_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<i64> = m.max_ids.values().copied().collect();
        let marks = vec!["?"; ids.len()].join(",");
        let sql = format!("SELECT {GPU_ROW_COLS} FROM gpu_snapshots WHERE id IN ({marks}) ORDER BY host, gpu_index");
        let mut stmt = conn.prepare(&sql)?;
        let out = stmt
            .query_map(rusqlite::params_from_iter(ids.iter()), map_gpu_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if out.len() == ids.len() {
            return Ok(out);
        }
        // A remembered newest row was pruned: rebuild from a full scan.
    }
    latest_gpus_full(conn)
}

/// Per-peer operator override that ignores budget throttling (MODERATE/CONSERVE/hard floor)
/// while still respecting true exhaustion (`EXHAUSTED`) and standby failover (`FAILOVER_READY`).
fn throttle_override_key(peer_id: &str) -> String {
    format!("budget.throttle_override.{peer_id}")
}

pub fn is_throttle_override_enabled(conn: &Connection, peer_id: &str) -> bool {
    let Some(raw) = get_meta(conn, &throttle_override_key(peer_id)) else {
        return false;
    };
    if raw == "1" || raw.eq_ignore_ascii_case("true") {
        return true;
    }
    serde_json::from_str::<serde_json::Value>(&raw)
        .ok()
        .and_then(|v| v.get("enabled").and_then(|b| b.as_bool()))
        .unwrap_or(false)
}

/// Evaluate whether `peer_id`'s throttle override is active, automatically clearing it when the
/// active account's weekly quota window resets so an override used to burn down before a reset
/// never silently leaks into the following cycle.
fn resolve_throttle_override(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    active_acc: Option<&AccountRecord>,
    now: DateTime<Utc>,
) -> bool {
    let key = throttle_override_key(peer_id);
    let Some(raw) = get_meta(conn, &key) else {
        return false;
    };
    if raw == "1" || raw.eq_ignore_ascii_case("true") {
        return true;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    if !v.get("enabled").and_then(|b| b.as_bool()).unwrap_or(false) {
        return false;
    }

    let recorded_acc = v.get("account_id").and_then(|s| s.as_str());
    let recorded_resets = v
        .get("resets_at")
        .and_then(|s| s.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));
    let baseline_rem = v.get("baseline_weekly_remaining_pct").and_then(|x| x.as_f64());
    let updated_at = v
        .get("updated_at")
        .and_then(|s| s.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));

    let mut clear_reason: Option<String> = None;
    if let Some(rec_reset) = recorded_resets {
        if now > rec_reset + ChronoDuration::seconds(60) {
            clear_reason = Some(format!(
                "past recorded weekly reset {}",
                rec_reset.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ));
        } else if let Some(acc) = active_acc {
            let same_acc = recorded_acc.map(|a| a == acc.account_id).unwrap_or(true);
            if same_acc {
                if let Some(cur_reset) = acc
                    .weekly_resets_at
                    .as_deref()
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc))
                {
                    if (cur_reset - rec_reset).num_hours() >= 24 {
                        clear_reason = Some(format!(
                            "weekly reset window advanced ({} -> {})",
                            rec_reset.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                            cur_reset.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                        ));
                    }
                }
            }
        }
    }
    if clear_reason.is_none() {
        if let (Some(base), Some(acc)) = (baseline_rem, active_acc) {
            let same_acc = recorded_acc.map(|a| a == acc.account_id).unwrap_or(true);
            if same_acc {
                if let Some(cur) = acc.weekly_remaining_pct {
                    if cur >= base + 20.0 {
                        clear_reason = Some(format!(
                            "weekly remaining jumped {base:.1}% -> {cur:.1}% (reset detected)"
                        ));
                    }
                }
            }
        }
    }
    if clear_reason.is_none() && recorded_resets.is_none() && baseline_rem.is_none() {
        if let Some(upd) = updated_at {
            if (now - upd).num_days() >= 7 {
                clear_reason = Some(format!(
                    "legacy override older than 7d (set {})",
                    upd.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                ));
            }
        }
    }

    if let Some(why) = clear_reason {
        let _ = delete_meta(conn, &key);
        let summary = format!(
            "Throttle override AUTO-CLEARED for {peer_id} ({why}); restored automatic pacing"
        );
        let _ = log_event(conn, "budget.throttle_override", "system", &summary, None);
        append_swarm_log(ws, "INFO", "budget", &summary);
        return false;
    }

    true
}

pub fn set_throttle_override(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    enabled: bool,
    reason: Option<&str>,
) -> Result<bool> {
    if !ws.config.peers.contains_key(peer_id) {
        anyhow::bail!("unknown peer '{peer_id}'");
    }
    let key = throttle_override_key(peer_id);
    if enabled {
        let now_s = now_iso();
        let active_meta: Option<(String, Option<f64>, Option<String>)> = conn
            .query_row(
                "SELECT account_id, weekly_remaining_pct, weekly_resets_at
                 FROM accounts
                 WHERE peer_id = ?1
                 ORDER BY is_active DESC, account_id ASC
                 LIMIT 1",
                params![peer_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .unwrap_or(None);
        let (account_id, baseline_rem, resets_at) = match active_meta {
            Some((aid, rem, rst)) => (Some(aid), rem, rst),
            None => (None, None, None),
        };
        let payload = serde_json::json!({
            "enabled": true,
            "updated_at": now_s,
            "reason": reason.map(str::trim).filter(|s| !s.is_empty()),
            "account_id": account_id,
            "baseline_weekly_remaining_pct": baseline_rem,
            "resets_at": resets_at,
        });
        set_meta(conn, &key, &payload.to_string())?;
        // Immediately auto-dismiss any unread throttling notices for this peer.
        let _ = conn.execute(
            "UPDATE operator_notices SET read_at = ?1
             WHERE kind = 'budget_notice' AND peer_id = ?2
               AND transition = 'throttled' AND read_at IS NULL",
            params![now_s, peer_id],
        );
    } else {
        delete_meta(conn, &key)?;
    }
    let summary = if enabled {
        format!(
            "Throttle override ENABLED for {peer_id}{}",
            reason
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|r| format!(" ({r})"))
                .unwrap_or_default()
        )
    } else {
        format!("Throttle override DISABLED for {peer_id} (restored automatic pacing)")
    };
    let _ = log_event(conn, "budget.throttle_override", "operator", &summary, None);
    append_swarm_log(ws, "INFO", "budget", &summary);
    invalidate_budget_cache();
    Ok(enabled)
}

/// How long `peerswarm serve` reuses one budget report (#528). The window sums over `token_deltas` cost about 300 ms,
/// and the snapshot, `/api/budget`, the schedulers and the notices all ask for the report.
pub const BUDGET_CACHE_TTL: Duration = Duration::from_secs(8);
static BUDGET_CACHE: crate::serve_cache::TtlSlot<BudgetReport> = crate::serve_cache::TtlSlot::new();

/// Forget the cached budget report, so the next reader computes it again. The server calls it around every operator
/// POST, so an override, refresh or switch made from the dashboard shows at once.
pub fn invalidate_budget_cache() {
    BUDGET_CACHE.invalidate();
}

/// Compute comprehensive subscription budget, pacing, GPU utilization, and scheduling advice.
/// Inside `peerswarm serve` (see `serve_cache`) a report is reused for up to [`BUDGET_CACHE_TTL`]; elsewhere it is
/// always fresh.
pub fn compute_budget_report(ws: &Workspace, conn: &Connection) -> Result<BudgetReport> {
    compute_budget_report_cached_at(ws, conn, Utc::now())
}

/// Cache-aware budget report for live wall-clock callers that already captured `now = Utc::now()`.
/// Reuses `BUDGET_CACHE` inside `peerswarm serve`, passing `now` to fresh computation on a cache
/// miss or whenever `serve_cache` is disabled.
pub(crate) fn compute_budget_report_cached_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<BudgetReport> {
    if !crate::serve_cache::enabled() {
        return compute_budget_report_fresh_at(ws, conn, now);
    }
    BUDGET_CACHE.get_or_compute(&ws.db_path, BUDGET_CACHE_TTL, || {
        compute_budget_report_fresh_at(ws, conn, now)
    })
}

/// Time-injected variant of [`compute_budget_report`] that evaluates fresh at `now`
/// (bypassing `BUDGET_CACHE`) so deterministic scheduling callers honor injected clocks.
pub fn compute_budget_report_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<BudgetReport> {
    compute_budget_report_fresh_at(ws, conn, now)
}

fn compute_budget_report_fresh_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<BudgetReport> {
    let t_30m = (now - ChronoDuration::minutes(30)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_1h = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_3h = (now - ChronoDuration::hours(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_24h = (now - ChronoDuration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let t_7d = (now - ChronoDuration::days(7)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let budget_cfg = &ws.config.budget;
    let target_reserve = budget_cfg.target_reserve_pct.clamp(0.0, 40.0);
    let hard_floor = budget_cfg.conserve_below_pct.clamp(0.0, 40.0);
    let mut peer_summaries = Vec::new();
    let mut total_monthly_usd = 0.0;
    let mut recommendations = Vec::new();

    for (peer_id, peer_cfg) in &ws.config.peers {
        let (accounts, times): (Vec<_>, Vec<_>) = accounts_with_times(conn, peer_id)?.into_iter().unzip();
        let active_acc_rec = accounts.iter().find(|a| a.is_active).or_else(|| accounts.first());
        let active_id = active_acc_rec
            .map(|a| a.account_id.clone())
            .unwrap_or_else(|| "default".to_string());
        let pace_mult = peer_cfg.pace_multiplier.clamp(0.25, 3.0);
        let throttle_override = resolve_throttle_override(ws, conn, peer_id, active_acc_rec, now);

        let mut acc_views = Vec::new();
        let mut peer_plan_usd = 0.0;
        let mut peer_tok_30m = 0i64;
        let mut peer_tok_1h = 0i64;
        let mut peer_tok_3h = 0i64;
        let mut peer_tok_24h = 0i64;
        let mut peer_tok_7d = 0i64;
        let mut peer_usd_30m = 0.0f64;
        let mut peer_usd_1h = 0.0f64;
        let mut peer_usd_3h = 0.0f64;
        let mut peer_usd_24h = 0.0f64;
        let mut peer_usd_7d = 0.0f64;
        let mut active_empirical_meta: Option<EmpiricalRate> = None;
        let mut sibling_empirical_meta: Option<(f64, EmpiricalRate)> = None;
        let default_model = Some(peer_cfg.model.as_str());

        for (acc, [weekly_at, five_hour_at, credits_at]) in accounts.iter().zip(times) {
            peer_plan_usd += acc.plan_usd;
            let tok_30m = sum_tokens(conn, peer_id, &acc.account_id, &t_30m, false)?;
            let tok_1h = sum_tokens(conn, peer_id, &acc.account_id, &t_1h, false)?;
            let tok_3h = sum_tokens(conn, peer_id, &acc.account_id, &t_3h, false)?;
            let tok_24h = sum_tokens(conn, peer_id, &acc.account_id, &t_24h, false)?;
            let tok_7d = sum_tokens(conn, peer_id, &acc.account_id, &t_7d, false)?;
            let sub_24h = sum_tokens(conn, peer_id, &acc.account_id, &t_24h, true)?;
            let usd_30m = sum_usd(conn, peer_id, &acc.account_id, &t_30m, default_model)?;
            let usd_1h = sum_usd(conn, peer_id, &acc.account_id, &t_1h, default_model)?;
            let usd_3h = sum_usd(conn, peer_id, &acc.account_id, &t_3h, default_model)?;
            let usd_24h = sum_usd(conn, peer_id, &acc.account_id, &t_24h, default_model)?;
            let usd_7d = sum_usd(conn, peer_id, &acc.account_id, &t_7d, default_model)?;
            peer_tok_30m += tok_30m;
            peer_tok_1h += tok_1h;
            peer_tok_3h += tok_3h;
            peer_tok_24h += tok_24h;
            peer_tok_7d += tok_7d;
            peer_usd_30m += usd_30m;
            peer_usd_1h += usd_1h;
            peer_usd_3h += usd_3h;
            peer_usd_24h += usd_24h;
            peer_usd_7d += usd_7d;

            // Target burn-down curve landing at `target_reserve` (~5%) at reset:
            //   ideal(u) = reserve + (100 - reserve) * u^pace_multiplier
            let ideal_weekly = acc
                .weekly_resets_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| {
                    let secs_left = (dt.with_timezone(&Utc) - now).num_seconds().max(0) as f64;
                    let u = (secs_left / (7.0 * 86400.0)).clamp(0.0, 1.0);
                    (target_reserve + (100.0 - target_reserve) * u.powf(pace_mult)).clamp(0.0, 100.0)
                });
            let pace_delta = match (acc.weekly_remaining_pct, ideal_weekly) {
                (Some(actual), Some(ideal)) => Some(((actual - ideal) * 10.0).round() / 10.0),
                _ => None,
            };

            let emp_meta = estimate_empirical_rate(conn, peer_id, &acc.account_id, default_model, now)?;
            if acc.is_active {
                active_empirical_meta = emp_meta.clone();
            } else if let Some(ref em) = emp_meta {
                let replace = sibling_empirical_meta
                    .as_ref()
                    .is_none_or(|(_, cur)| em.net_pct_drop > cur.net_pct_drop);
                if replace {
                    sibling_empirical_meta = Some((acc.plan_usd, em.clone()));
                }
            }
            let empirical = emp_meta.as_ref().map(|e| e.tokens_per_pct);
            let empirical_usd = emp_meta
                .as_ref()
                .map(|e| e.usd_per_pct)
                .filter(|&u| u > 0.0)
                .map(|u| (u * 100.0).round() / 100.0);
            let est_hours_left = match (acc.weekly_remaining_pct, emp_meta.as_ref()) {
                (Some(rem), Some(emp)) => {
                    let usd_hr = blended_rate_per_hr(usd_30m, usd_3h, usd_24h);
                    let tok_hr = blended_tokens_per_hr(tok_30m, tok_3h, tok_24h);
                    if emp.usd_per_pct > 0.0 && usd_hr > 0.0 {
                        Some(((rem * emp.usd_per_pct) / usd_hr * 10.0).round() / 10.0)
                    } else if emp.tokens_per_pct > 0.0 && tok_hr > 0.0 {
                        Some(((rem * emp.tokens_per_pct) / tok_hr * 10.0).round() / 10.0)
                    } else {
                        None
                    }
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
                paid_usage: saved_paid(conn, peer_id, &acc.account_id).map(|reading| PaidUsageView { state: "unknown", reading }),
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
                usd_1h: (usd_1h * 100.0).round() / 100.0,
                usd_24h: (usd_24h * 100.0).round() / 100.0,
                usd_7d: (usd_7d * 100.0).round() / 100.0,
                empirical_tokens_per_pct: empirical,
                empirical_usd_per_pct: empirical_usd,
                est_hours_left,
            });
        }

        total_monthly_usd += peer_plan_usd;

        // Unified multi-account staggered-reset pacing & confidence-scaled throttling.
        // If a freshly switched active account has no drop history yet (e.g. secondary at 100%),
        // borrow the sibling account's empirical $/1% & tokens/1% scaled by plan ratio so pool
        // burn projections stay calibrated continuously across switches.
        let active_acc = accounts.iter().find(|a| a.is_active);
        if active_empirical_meta.is_none() {
            if let Some((sib_plan, sib_emp)) = sibling_empirical_meta {
                let active_plan = active_acc.map(|a| a.plan_usd).unwrap_or(0.0);
                let scale = if active_plan > 0.0 && sib_plan > 0.0 {
                    active_plan / sib_plan
                } else {
                    1.0
                };
                active_empirical_meta = Some(EmpiricalRate {
                    tokens_per_pct: sib_emp.tokens_per_pct * scale,
                    usd_per_pct: sib_emp.usd_per_pct * scale,
                    net_pct_drop: sib_emp.net_pct_drop,
                    sample_hours: sib_emp.sample_hours,
                });
            }
        }
        let active_eff_rem = active_acc.and_then(|a| effective_remaining(a, now));
        let active_exhausted = active_acc
            .map(|a| (a.exhausted && !account_past_reset(a, now)) || active_eff_rem.map(|r| r <= 0.5).unwrap_or(false))
            .unwrap_or(false);

        let standby_ready: Vec<&AccountRecord> = accounts
            .iter()
            .filter(|a| !a.is_active && is_standby_available(a, budget_cfg.failover_below_pct, now))
            .collect();
        let standby_above_floor = standby_ready.iter().any(|a| {
            effective_remaining(a, now)
                .map(|r| r > hard_floor)
                .unwrap_or(true) // unchecked standby assumed fresh ("try switch and see")
        });

        let pool_decision = evaluate_pool_pacing_and_throttle(
            &accounts,
            active_acc,
            active_eff_rem,
            active_exhausted,
            &standby_ready,
            standby_above_floor,
            active_empirical_meta.as_ref(),
            peer_tok_30m,
            peer_tok_3h,
            peer_tok_24h,
            peer_usd_30m,
            peer_usd_3h,
            peer_usd_24h,
            target_reserve,
            hard_floor,
            budget_cfg.moderate_below_pct,
            budget_cfg.failover_below_pct,
            pace_mult,
            now,
        );
        let mut routing_status = pool_decision.routing_status;
        let mut routing_weight = pool_decision.routing_weight;
        let mut routing_reason = pool_decision.routing_reason;
        let mut pool_pacing = pool_decision.pacing;

        // Operator throttle override: ignore MODERATE/CONSERVE (including 5% hard floor) so the
        // operator can deliberately burn down quota (e.g. ahead of a reset), while preserving
        // true EXHAUSTED and FAILOVER_READY safety states.
        if throttle_override && matches!(routing_status.as_str(), "MODERATE" | "CONSERVE") {
            routing_reason = format!(
                "throttle override active (ignoring {}: {})",
                routing_status, routing_reason
            );
            routing_status = "FULL".to_string();
            routing_weight = 1.0;
            pool_pacing.throttle_mode = "override".to_string();
        } else if throttle_override && routing_status == "FULL" {
            pool_pacing.throttle_mode = "override".to_string();
        }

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

        // Finalize per-account `budget_state` now that peer `routing_status` is known (§9.1).
        // Routine narrow-band predictive pacing (>20% remaining, weight > 0.65) stays calm
        // (`healthy`) instead of lighting up orange warning pills on every pacing wiggle.
        let is_material_peer_throttle = is_material_throttle_state(
            &routing_status,
            routing_weight,
            &pool_pacing.throttle_mode,
            throttle_override,
            active_eff_rem,
            standby_ready.len(),
        );
        for av in &mut acc_views {
            av.budget_state = compute_account_budget_state(
                av.consuming_credits,
                av.exhausted,
                av.weekly_remaining_pct,
                av.credits_balance,
                av.is_active && is_material_peer_throttle,
            )
            .to_string();
        }

        if routing_status == "EXHAUSTED" || is_material_peer_throttle {
            recommendations.push(format!(
                "{peer_id} ({}): {routing_status} — {routing_reason}",
                peer_cfg.vendor
            ));
        } else if routing_status == "FAILOVER_READY" {
            recommendations.push(format!(
                "{peer_id}: {routing_reason} (run `peerswarm account switch {peer_id}` or let auto-failover switch on idle)"
            ));
        }

        // Plan-weighted weekly pace delta across all accounts that have a valid pace reading.
        let pool_pace_delta_pct = {
            let mut w_sum = 0.0;
            let mut p_sum = 0.0;
            for av in &acc_views {
                if let Some(pd) = av.pace_delta_pct {
                    let w = if av.plan_usd > 0.0 { av.plan_usd } else { 1.0 };
                    p_sum += pd * w;
                    w_sum += w;
                }
            }
            if w_sum > 0.0 {
                Some(((p_sum / w_sum) * 10.0).round() / 10.0)
            } else {
                None
            }
        };
        pool_pacing.pool_pace_delta_pct = pool_pace_delta_pct;

        // Multi-account pool-aware execution bias:
        // - use pool projected excess above reserve (falling back to pool weekly pace delta,
        //   then active pace delta) so a low active account backed by a fresh standby gets a
        //   positive surplus bias instead of an active-only pace penalty;
        // - scale standby bonus by actual usable standby capacity above the reserve floor so a
        //   nearly-empty standby (e.g. 3.8%) never scores the same +8 as a fresh 100% standby.
        let base_plan = active_acc
            .map(|a| a.plan_usd)
            .filter(|&p| p > 0.0)
            .unwrap_or(200.0);
        let standby_usable_pct: f64 = standby_ready
            .iter()
            .map(|a| {
                let w = if a.plan_usd > 0.0 { a.plan_usd / base_plan } else { 1.0 };
                let rem = effective_remaining(a, now).unwrap_or(100.0); // unchecked standby assumed fresh
                (rem - hard_floor).max(0.0) * w
            })
            .sum();
        let pool_pace_signal = pool_pacing
            .projected_excess_above_reserve_pct
            .or(pool_pace_delta_pct)
            .or_else(|| acc_views.iter().find(|a| a.is_active).and_then(|a| a.pace_delta_pct));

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
            throttle_override,
            execution_bias: crate::schedule::budget_execution_bias_with_standby_pct(
                routing_weight,
                pool_pace_signal,
                standby_usable_pct,
            ),
            standby_accounts_ready: standby_ready.len(),
            routing_reason,
            pacing: Some(pool_pacing),
            usage_probe: current_usage_probe_status_at(ws, conn, peer_id, now),
            tokens_1h: peer_tok_1h,
            tokens_24h: peer_tok_24h,
            tokens_7d: peer_tok_7d,
            usd_1h: (peer_usd_1h * 100.0).round() / 100.0,
            usd_24h: (peer_usd_24h * 100.0).round() / 100.0,
            usd_7d: (peer_usd_7d * 100.0).round() / 100.0,
            accounts: acc_views,
        });
    }

    // Cluster & throughput metrics (scope average to primary alert_hosts when configured
    // so idle build seeds do not dilute primary RTX compute utilization).
    let gpus = latest_gpus_for_workspace(ws, conn)?;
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
    // Split queued tickets into GPU/Spark waiters and gate/build waiters (#708): an
    // `export-mem`/`build`/`maxq` queue must not read as a GPU/Spark backlog while GPUs sit idle.
    let gpu_spark_locks = crate::schedule::gpu_spark_backlog_locks(ws);
    let mut queued_hw_tickets = 0usize;
    let mut oldest_queued_hw_ts: Option<DateTime<Utc>> = None;
    let mut queued_gpu_spark_tickets = 0usize;
    let mut oldest_gpu_spark_ts: Option<DateTime<Utc>> = None;
    let mut queued_gpu_spark_by_lock: BTreeMap<String, usize> = BTreeMap::new();
    let mut queued_gate_build_tickets = 0usize;
    let mut oldest_gate_build_ts: Option<DateTime<Utc>> = None;
    let mut queued_gate_build_by_lock: BTreeMap<String, usize> = BTreeMap::new();
    {
        let keep_oldest = |slot: &mut Option<DateTime<Utc>>, ts: Option<DateTime<Utc>>| {
            if let Some(t) = ts {
                if slot.is_none_or(|cur| t < cur) {
                    *slot = Some(t);
                }
            }
        };
        let mut stmt = conn
            .prepare("SELECT resources_json, created_at FROM resource_tickets WHERE state = 'queued'")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (raw, created_at) = row?;
            let ts = DateTime::parse_from_rfc3339(&created_at)
                .ok()
                .map(|dt| dt.with_timezone(&Utc));
            queued_hw_tickets += 1;
            keep_oldest(&mut oldest_queued_hw_ts, ts);
            // An unreadable lock list keeps the old conservative behaviour: count it as GPU/Spark.
            let Ok(locks) = serde_json::from_str::<Vec<String>>(&raw) else {
                queued_gpu_spark_tickets += 1;
                keep_oldest(&mut oldest_gpu_spark_ts, ts);
                continue;
            };
            if crate::schedule::is_gpu_spark_backlog_ticket(&locks, &gpu_spark_locks) {
                queued_gpu_spark_tickets += 1;
                keep_oldest(&mut oldest_gpu_spark_ts, ts);
                for l in locks
                    .iter()
                    .filter(|l| crate::schedule::is_gpu_spark_lock(l, &gpu_spark_locks))
                {
                    *queued_gpu_spark_by_lock.entry(l.clone()).or_insert(0) += 1;
                }
            } else {
                queued_gate_build_tickets += 1;
                keep_oldest(&mut oldest_gate_build_ts, ts);
                for l in &locks {
                    *queued_gate_build_by_lock.entry(l.clone()).or_insert(0) += 1;
                }
            }
        }
    }
    let age_mins = |ts: Option<DateTime<Utc>>| ts.map(|dt| (now - dt).num_minutes().max(0));
    let oldest_queued_hw_mins = age_mins(oldest_queued_hw_ts);
    let oldest_queued_gpu_spark_mins = age_mins(oldest_gpu_spark_ts);
    let oldest_queued_gate_build_mins = age_mins(oldest_gate_build_ts);
    let hw_queue_pressure = lock_queue_pressure(
        queued_gpu_spark_tickets,
        oldest_queued_gpu_spark_mins,
        budget_cfg.max_queued_hw_before_throttle,
    );
    let gate_build_queue_pressure = lock_queue_pressure(
        queued_gate_build_tickets,
        oldest_queued_gate_build_mins,
        budget_cfg.max_queued_hw_before_throttle,
    );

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
            "GPU/Spark queue backlog HIGH: {} waiter(s) queued ({}; oldest {}m) — avoid spawning more GPU/Spark-bound tasks until the queue drains",
            queued_gpu_spark_tickets,
            fmt_lock_counts(&queued_gpu_spark_by_lock),
            oldest_queued_gpu_spark_mins.unwrap_or(0)
        ));
    }
    if gate_build_queue_pressure == "high" {
        recommendations.push(format!(
            "Gate/build queue backlog HIGH: {} waiter(s) queued ({}; oldest {}m) — export/build/gate work will wait; GPU/Spark dispatch is not held by it",
            queued_gate_build_tickets,
            fmt_lock_counts(&queued_gate_build_by_lock),
            oldest_queued_gate_build_mins.unwrap_or(0)
        ));
    }
    if rebase_risk == "high" {
        recommendations.push(format!(
            "Rebase risk HIGH: {} merges pending (oldest {}m) — prioritize landing/rebasing merges before opening more overlapping branches",
            pending_merges,
            oldest_pending_merge_mins.unwrap_or(0)
        ));
    }
    if gpu_feed_status == "underutilized" && queued_gpu_spark_tickets == 0 {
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

    let utility_usage = compute_utility_usage_report_at(conn, 24, now).unwrap_or_default();
    let openrouter_usage = compute_openrouter_usage_report_at(conn, 24, now).unwrap_or_default();

    Ok(BudgetReport {
        generated_at: now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        usage_probe_interval_secs: usage_probe_interval_secs(ws),
        standby_probe_interval_secs: ws.config.budget.standby_probe_interval_secs,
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
            queued_hw_tickets,
            oldest_queued_hw_mins,
            hw_queue_pressure,
            queued_gpu_spark_tickets,
            oldest_queued_gpu_spark_mins,
            queued_gpu_spark_by_lock,
            queued_gate_build_tickets,
            oldest_queued_gate_build_mins,
            queued_gate_build_by_lock,
            gate_build_queue_pressure,
        },
        recommendations,
        utility_usage,
        openrouter_usage,
    })
}

/// On-demand manual refresh for a specific configured standby account (or delegates to
/// `refresh_peer_budget` if `account_id` is currently active). Runs an isolated ephemeral CLI
/// probe without touching the active coordinator's tmux session.
pub fn refresh_standby_account_budget(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<BudgetRefreshOutcome> {
    use BudgetRefreshOutcome::*;
    let Some(peer) = ws.config.peers.get(peer_id) else {
        return Ok(UnknownPeer);
    };
    if !matches!(peer.cli.as_str(), "claude" | "agy" | "codex" | "grok") {
        return Ok(Unsupported);
    }
    let active_id = crate::accounts::active_account_id(conn, peer_id)?;
    if account_id == active_id {
        return refresh_peer_budget(ws, conn, peer_id);
    }
    let accounts = peer.effective_accounts();
    if !accounts.iter().any(|a| a.id == account_id) {
        return Ok(UnknownPeer);
    }
    let cooldown_key = format!("budget.refresh.{peer_id}.{account_id}");
    if let Some(last) = get_meta(conn, &cooldown_key)
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
    {
        let remaining = 30 - (Utc::now() - last.with_timezone(&Utc)).num_seconds();
        if remaining > 0 {
            return Ok(RateLimited {
                retry_after_secs: remaining.min(30),
            });
        }
    }
    set_meta(conn, &cooldown_key, &now_iso())?;
    let outcome = probe_standby_account(ws, conn, peer_id, account_id)?;
    if !outcome.probed {
        if is_standby_login_required_note(&outcome.note) {
            return Ok(LoginRequired {
                account_id: account_id.to_string(),
            });
        }
        return Ok(NoReading);
    }
    let observed_at = now_iso();
    let exhausted = outcome
        .weekly_remaining_pct
        .is_some_and(|w| w <= 0.0)
        || outcome.five_hour_remaining_pct.is_some_and(|h| h <= 0.0);
    let reading = ParsedUsage {
        weekly_remaining_pct: outcome.weekly_remaining_pct,
        five_hour_remaining_pct: outcome.five_hour_remaining_pct,
        weekly_resets_at: outcome.weekly_resets_at,
        source: "standby_probe".to_string(),
        ..Default::default()
    };
    Ok(Refreshed {
        account_id: account_id.to_string(),
        observed_at,
        reading,
        exhausted,
    })
}

fn is_bare_official_deepseek_model(model: &str) -> bool {
    let m = model.trim().to_ascii_lowercase();
    m.starts_with("deepseek") && !m.contains('/')
}

fn detect_ocr_run_openrouter_config(run_dir: &Path) -> (Option<bool>, Option<String>) {
    let cfg_path = run_dir.join("ocr-home").join("config.json");
    let Ok(raw) = std::fs::read_to_string(&cfg_path) else {
        return (None, None);
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return (None, None);
    };
    let has_or_provider = v
        .get("provider")
        .and_then(|x| x.as_str())
        .map(|s| s.eq_ignore_ascii_case("openrouter"))
        .unwrap_or(false)
        || v.get("providers")
            .and_then(|p| p.get("openrouter"))
            .is_some();
    if has_or_provider {
        let url = v
            .get("providers")
            .and_then(|p| p.get("openrouter"))
            .and_then(|o| o.get("url"))
            .and_then(|u| u.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        return (Some(true), url);
    }
    if v.get("llm").is_some() {
        return (Some(false), None);
    }
    (None, None)
}

/// Ingest exact per-request model/token/cache usage from one OCR run directory's session JSONL(s)
/// into `llm_utility_usage` (deduplicated by `ref_id = "ocr:<session>:<uuid>"`).
pub fn ingest_ocr_run_dir_usage(
    conn: &Connection,
    run_dir: &Path,
    api_base: &str,
    fallback_model: &str,
) -> Result<usize> {
    let sessions_root = run_dir.join("ocr-home").join("sessions");
    if !sessions_root.is_dir() {
        return Ok(0);
    }
    let (dir_uses_openrouter, dir_or_url) = detect_ocr_run_openrouter_config(run_dir);
    let mut jsonl_files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&sessions_root) {
        for ent in entries.flatten() {
            let p = ent.path();
            if p.is_dir() {
                if let Ok(sub) = std::fs::read_dir(&p) {
                    for s in sub.flatten() {
                        let sp = s.path();
                        if sp.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                            jsonl_files.push(sp);
                        }
                    }
                }
            } else if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                jsonl_files.push(p);
            }
        }
    }
    let mut inserted = 0usize;
    for path in jsonl_files {
        let Ok(file) = std::fs::File::open(&path) else {
            continue;
        };
        let reader = std::io::BufReader::new(file);
        for (line_idx, line) in reader.lines().enumerate() {
            let Ok(line) = line else {
                continue;
            };
            if !line.contains("\"usage\"") {
                continue;
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            let Some(u) = v.get("usage").filter(|x| x.is_object()) else {
                continue;
            };
            let raw_prompt = u
                .get("prompt_tokens")
                .or_else(|| u.get("input_tokens"))
                .and_then(|x| x.as_i64())
                .unwrap_or(0)
                .max(0);
            let output_tokens = u
                .get("completion_tokens")
                .or_else(|| u.get("output_tokens"))
                .and_then(|x| x.as_i64())
                .unwrap_or(0)
                .max(0);
            let cache_read_tokens = u
                .get("cache_read_tokens")
                .or_else(|| u.get("prompt_cache_hit_tokens"))
                .or_else(|| u.get("prompt_tokens_details").and_then(|d| d.get("cached_tokens")))
                .and_then(|x| x.as_i64())
                .unwrap_or(0)
                .max(0);
            let cache_write_tokens = u
                .get("cache_write_tokens")
                .or_else(|| u.get("prompt_tokens_details").and_then(|d| d.get("cache_write_tokens")))
                .and_then(|x| x.as_i64())
                .unwrap_or(0)
                .max(0);
            if raw_prompt == 0 && output_tokens == 0 && cache_read_tokens == 0 && cache_write_tokens == 0 {
                continue;
            }
            // OpenAI/OpenRouter include cached tokens inside `prompt_tokens`; Anthropic Messages
            // API reports disjoint `input_tokens` (often < `cache_read_tokens`). Handle both.
            let input_tokens = if cache_read_tokens > 0 && raw_prompt >= cache_read_tokens {
                raw_prompt - cache_read_tokens
            } else {
                raw_prompt
            };
            let model = v
                .get("model")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(fallback_model);
            let cost_usd = u
                .get("cost")
                .and_then(|x| x.as_f64())
                .filter(|c| c.is_finite() && *c > 0.0 && *c <= 1000.0)
                .or_else(|| {
                    u.get("cost_details")
                        .and_then(|d| d.get("upstream_inference_cost"))
                        .and_then(|x| x.as_f64())
                        .filter(|c| c.is_finite() && *c > 0.0 && *c <= 1000.0)
                });
            let effective_api_base: &str = if is_bare_official_deepseek_model(model) {
                "https://api.deepseek.com/v1"
            } else if dir_uses_openrouter == Some(false) {
                if !crate::ocr::is_openrouter_api(api_base) {
                    api_base
                } else if model.to_ascii_lowercase().contains("deepseek") {
                    "https://api.deepseek.com/v1"
                } else {
                    "direct"
                }
            } else if let Some(ref url) = dir_or_url {
                url.as_str()
            } else {
                api_base
            };
            let session_id = v
                .get("sessionId")
                .and_then(|x| x.as_str())
                .unwrap_or("sess");
            let uuid = v
                .get("uuid")
                .and_then(|x| x.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| format!("L{line_idx}"));
            let ref_id = format!("ocr:{session_id}:{uuid}");
            let ts = v
                .get("timestamp")
                .and_then(|x| x.as_str())
                .filter(|s| DateTime::parse_from_rfc3339(s).is_ok());
            let call_usage = crate::summarizer::ChatCallUsage {
                input_tokens,
                cache_read_tokens,
                cache_write_tokens,
                output_tokens,
                cost_usd,
                generation_id: None,
            };
            if crate::summarizer::record_utility_usage(
                conn,
                "ocr",
                "ocr_review",
                "ocr",
                effective_api_base,
                model,
                &call_usage,
                true,
                Some(&ref_id),
                ts,
            )
            .is_ok()
            {
                inserted += 1;
            }
        }
    }
    Ok(inserted)
}

/// Scan recent OCR run dirs under `ws.caches_dir/ocr-runs` (last 48h) to backfill / capture any
/// live or preserved OCR sessions idempotently.
pub fn sync_ocr_openrouter_usage(ws: &Workspace, conn: &Connection) -> Result<usize> {
    let ocr_root = ws.caches_dir.join("ocr-runs");
    if !ocr_root.is_dir() {
        return Ok(0);
    }
    let cutoff = std::time::SystemTime::now()
        .checked_sub(std::time::Duration::from_secs(48 * 3600))
        .unwrap_or(std::time::UNIX_EPOCH);
    let api_base = ws.config.ocr.api_base.as_str();
    let mut total = 0usize;
    if let Ok(entries) = std::fs::read_dir(&ocr_root) {
        for ent in entries.flatten() {
            let p = ent.path();
            if !p.is_dir() {
                continue;
            }
            let recent = ent
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .map(|mt| mt >= cutoff)
                .unwrap_or(true);
            if !recent {
                continue;
            }
            total += ingest_ocr_run_dir_usage(conn, &p, api_base, "openrouter/unknown").unwrap_or(0);
        }
    }
    Ok(total)
}

fn resolve_openrouter_key_for_telemetry(ws: &Workspace) -> Option<String> {
    let read_file = |raw_path: &str| -> Option<String> {
        let expanded = crate::config::expand_env_value(raw_path);
        let content = std::fs::read_to_string(expanded).ok()?;
        for line in content.lines() {
            let t = line.trim();
            if t.is_empty() || t.starts_with('#') {
                continue;
            }
            let val = t
                .split_once('=')
                .map(|(_, rhs)| rhs.trim().trim_matches('"').trim_matches('\''))
                .unwrap_or(t);
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
        None
    };
    if crate::ocr::is_openrouter_api(&ws.config.ocr.api_base) {
        if let Some(ref f) = ws.config.ocr.api_key_file {
            if let Some(k) = read_file(f) {
                return Some(k);
            }
        }
    }
    if ws.config.summarizer.api_base.contains("openrouter.ai") {
        if let Some(k) = crate::summarizer::resolve_api_key(ws) {
            return Some(k);
        }
    }
    None
}

/// Poll OpenRouter `/api/v1/key` and `/api/v1/credits` at most once per UTC hour (or when forced)
/// and persist an hourly snapshot into `openrouter_hourly_snapshots`.
pub fn poll_openrouter_hourly_snapshot(ws: &Workspace, conn: &Connection, force: bool) -> Result<bool> {
    // The periodic collector and operator route run on separate threads. Never let two
    // polls replace the same hour out of order, or start a second upstream request in flight.
    static POLL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = match POLL.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
    };
    let Some(api_key) = resolve_openrouter_key_for_telemetry(ws) else {
        return Ok(false);
    };
    let agent = ureq::AgentBuilder::new()
        .redirects(0)
        .timeout_connect(std::time::Duration::from_secs(5))
        .timeout_read(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(12))
        .build();
    poll_openrouter_hourly_snapshot_with(conn, force, Utc::now(), |url| {
        let resp = agent
            .get(url)
            .set("Authorization", &format!("Bearer {api_key}"))
            .call()
            .ok()?;
        let body = resp.into_string().ok()?;
        serde_json::from_str(&body).ok()
    })
}

fn poll_openrouter_hourly_snapshot_with(
    conn: &Connection,
    force: bool,
    now: DateTime<Utc>,
    mut fetch_json: impl FnMut(&str) -> Option<serde_json::Value>,
) -> Result<bool> {
    let hour_bucket = now.format("%Y-%m-%dT%H:00:00Z").to_string();
    if !force {
        let exists: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM openrouter_hourly_snapshots WHERE hour_bucket = ?1",
                params![hour_bucket],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if exists > 0 {
            return Ok(false);
        }
    }
    let key_json = fetch_json("https://openrouter.ai/api/v1/key");
    let credits_json = fetch_json("https://openrouter.ai/api/v1/credits");
    let kd = key_json.as_ref().and_then(|v| v.get("data")).filter(|v| v.is_object());
    let cd = credits_json.as_ref().and_then(|v| v.get("data")).filter(|v| v.is_object());
    let f = |o: Option<&serde_json::Value>, k: &str| -> Option<f64> {
        o.and_then(|v| v.get(k))
            .and_then(|x| x.as_f64())
            .filter(|n| n.is_finite())
    };
    // An error payload or malformed/empty data is not a new reading.
    let key_ok = ["usage", "usage_daily", "byok_usage", "byok_usage_daily", "byok_usage_weekly", "byok_usage_monthly"]
        .iter().any(|k| f(kd, k).is_some());
    let credits_ok = f(cd, "total_credits").is_some() && f(cd, "total_usage").is_some();
    if !key_ok && !credits_ok {
        return Ok(false);
    }
    let kd = kd.filter(|_| key_ok);
    let cd = cd.filter(|_| credits_ok);
    // A successful endpoint advances independently, even if the other loses access permanently.
    // Preserve its previous successful reading on a forced same-hour partial poll; later hours
    // can select the last successful endpoint from the older rows. The raw payload records the
    // separate observation times and the outcome of this poll (legacy rows use fetched_at).
    let prior: Option<(String, Option<String>, bool, bool)> = conn.query_row(
        "SELECT fetched_at, raw_json,
                usage_total_usd IS NOT NULL OR usage_daily_usd IS NOT NULL
                OR byok_total_usd IS NOT NULL OR byok_daily_usd IS NOT NULL
                OR byok_weekly_usd IS NOT NULL OR byok_monthly_usd IS NOT NULL,
                credits_total_usd IS NOT NULL AND credits_used_usd IS NOT NULL
         FROM openrouter_hourly_snapshots WHERE hour_bucket = ?1",
        params![hour_bucket],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).optional()?;
    let past: serde_json::Value = prior.as_ref().and_then(|(_, raw, _, _)| raw.as_deref())
        .and_then(|raw| serde_json::from_str(raw).ok()).unwrap_or_default();
    let fetched_at = observed_iso(now);
    let observation = |name: &str, refreshed: bool| -> Option<&str> {
        if refreshed { return Some(fetched_at.as_str()); }
        past.get(&format!("{name}_observed_at")).and_then(|v| v.as_str())
            .or_else(|| prior.as_ref()
                .filter(|(_, _, has_key, has_credits)| if name == "key" { *has_key } else { *has_credits })
                .map(|(at, _, _, _)| at.as_str()))
    };
    let raw = serde_json::json!({
        "key": if key_ok { kd } else { past.get("key") },
        "credits": if credits_ok { cd } else { past.get("credits") },
        "key_observed_at": observation("key", key_ok),
        "credits_observed_at": observation("credits", credits_ok),
        "key_refreshed": key_ok,
        "credits_refreshed": credits_ok,
    }).to_string();
    conn.execute(
        "INSERT INTO openrouter_hourly_snapshots (
            hour_bucket, usage_total_usd, usage_daily_usd,
            byok_total_usd, byok_daily_usd, byok_weekly_usd, byok_monthly_usd,
            credits_total_usd, credits_used_usd, raw_json, fetched_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(hour_bucket) DO UPDATE SET
            usage_total_usd = CASE WHEN ?12 THEN excluded.usage_total_usd ELSE usage_total_usd END,
            usage_daily_usd = CASE WHEN ?12 THEN excluded.usage_daily_usd ELSE usage_daily_usd END,
            byok_total_usd = CASE WHEN ?12 THEN excluded.byok_total_usd ELSE byok_total_usd END,
            byok_daily_usd = CASE WHEN ?12 THEN excluded.byok_daily_usd ELSE byok_daily_usd END,
            byok_weekly_usd = CASE WHEN ?12 THEN excluded.byok_weekly_usd ELSE byok_weekly_usd END,
            byok_monthly_usd = CASE WHEN ?12 THEN excluded.byok_monthly_usd ELSE byok_monthly_usd END,
            credits_total_usd = CASE WHEN ?13 THEN excluded.credits_total_usd ELSE credits_total_usd END,
            credits_used_usd = CASE WHEN ?13 THEN excluded.credits_used_usd ELSE credits_used_usd END,
            raw_json = excluded.raw_json, fetched_at = excluded.fetched_at",
        params![
            hour_bucket,
            f(kd, "usage"),
            f(kd, "usage_daily"),
            f(kd, "byok_usage"),
            f(kd, "byok_usage_daily"),
            f(kd, "byok_usage_weekly"),
            f(kd, "byok_usage_monthly"),
            f(cd, "total_credits"),
            f(cd, "total_usage"),
            raw,
            fetched_at,
            key_ok,
            credits_ok,
        ],
    )?;
    let prune_before = (now - ChronoDuration::days(14))
        .format("%Y-%m-%dT%H:00:00Z")
        .to_string();
    // Retain the normal 14-day history plus at most two older rows holding the latest
    // successful endpoint readings. Until an endpoint recovers, its last known reading
    // remains available with its original timestamp; the other endpoint keeps advancing.
    let _ = conn.execute(
        "DELETE FROM openrouter_hourly_snapshots WHERE hour_bucket < ?1
         AND hour_bucket NOT IN (
            SELECT hour_bucket FROM openrouter_hourly_snapshots
              WHERE usage_total_usd IS NOT NULL OR usage_daily_usd IS NOT NULL
                 OR byok_total_usd IS NOT NULL OR byok_daily_usd IS NOT NULL
                 OR byok_weekly_usd IS NOT NULL OR byok_monthly_usd IS NOT NULL
              ORDER BY hour_bucket DESC LIMIT 1)
         AND hour_bucket NOT IN (
            SELECT hour_bucket FROM openrouter_hourly_snapshots
              WHERE credits_total_usd IS NOT NULL AND credits_used_usd IS NOT NULL
              ORDER BY hour_bucket DESC LIMIT 1)",
        params![prune_before],
    );
    Ok(true)
}

/// Build the 24h broad-area breakdown for DeepSeek usage (internal utility calls plus any DeepSeek
/// OCR fallback runs), splitting spend between OpenRouter DeepSeek and official DeepSeek API
/// (calculated from listed rates). Blends historical `summarizer_calls` rows prior to the earliest
/// metered utility row so the pie chart is populated immediately on rollout.
pub fn compute_utility_usage_report(conn: &Connection, window_hours: u64) -> Result<UtilityUsageReport> {
    compute_utility_usage_report_at(conn, window_hours, Utc::now())
}

pub fn compute_utility_usage_report_at(
    conn: &Connection,
    window_hours: u64,
    now: DateTime<Utc>,
) -> Result<UtilityUsageReport> {
    let since = (now - ChronoDuration::hours(window_hours.max(1) as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut by_area: BTreeMap<String, UtilityAreaUsage> = BTreeMap::new();
    let mut cache_write_by_area: BTreeMap<String, i64> = BTreeMap::new();
    let mut earliest_metered: Option<String> = None;
    let mut openrouter_deepseek_cost_usd = 0.0f64;
    let mut official_deepseek_cost_usd = 0.0f64;

    if let Ok(mut stmt) = conn.prepare(
        "SELECT source, area, model, via_openrouter,
                COALESCE(input_tokens, 0),
                COALESCE(cache_read_tokens, 0),
                COALESCE(cache_write_tokens, 0),
                COALESCE(output_tokens, 0),
                COALESCE(cost_usd, 0.0),
                created_at
         FROM llm_utility_usage
         WHERE (source = 'utility' OR LOWER(model) LIKE '%deepseek%')
           AND created_at >= ?1",
    ) {
        if let Ok(rows) = stmt.query_map(params![since], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, f64>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        }) {
            for row in rows.flatten() {
                let (source, area, model, via_or, inp, cr, cw, out, stored_cost, created_at) = row;
                if source == "utility" {
                    if let Some(ts) = created_at {
                        if earliest_metered.as_deref().map(|e| ts.as_str() < e).unwrap_or(true) {
                            earliest_metered = Some(ts);
                        }
                    }
                }
                let is_official = via_or == 0 || is_bare_official_deepseek_model(&model);
                let is_deepseek = model.to_ascii_lowercase().contains("deepseek");
                let listed_cost = token_cost_usd("deepseek", &model, None, inp, cr, cw, out);
                let eff_cost = if is_official {
                    listed_cost
                } else if stored_cost > 0.0 {
                    stored_cost
                } else if inp + cr + cw + out > 0 {
                    listed_cost
                } else {
                    0.0
                };
                if is_deepseek {
                    if is_official {
                        official_deepseek_cost_usd += eff_cost;
                    } else {
                        openrouter_deepseek_cost_usd += eff_cost;
                    }
                }
                let eff_area = if source == "ocr" {
                    "ocr_fallback".to_string()
                } else {
                    area
                };
                let entry = by_area.entry(eff_area.clone()).or_insert_with(|| UtilityAreaUsage {
                    label: crate::summarizer::utility_area_label(&eff_area).to_string(),
                    area: eff_area.clone(),
                    ..Default::default()
                });
                entry.calls += 1;
                entry.input_tokens += inp;
                entry.cache_read_tokens += cr;
                entry.output_tokens += out;
                entry.cost_usd += eff_cost;
                *cache_write_by_area.entry(eff_area).or_insert(0) += cw;
            }
        }
    }

    // Blend older unmetered `summarizer_calls` rows (before `earliest_metered`) so the pie chart
    // is never blank during the first 24h after upgrading.
    let mut has_unmetered_history = false;
    let hist_sql = if earliest_metered.is_some() {
        "SELECT entity_type, COUNT(*) FROM summarizer_calls WHERE created_at >= ?1 AND created_at < ?2 GROUP BY entity_type"
    } else {
        "SELECT entity_type, COUNT(*) FROM summarizer_calls WHERE created_at >= ?1 GROUP BY entity_type"
    };
    if let Ok(mut stmt) = conn.prepare(hist_sql) {
        let hist_rows: Vec<(String, i64)> = if let Some(ref em) = earliest_metered {
            stmt.query_map(params![since, em], |r| Ok((r.get(0)?, r.get(1)?)))
                .ok()
                .map(|it| it.flatten().collect())
                .unwrap_or_default()
        } else {
            stmt.query_map(params![since], |r| Ok((r.get(0)?, r.get(1)?)))
                .ok()
                .map(|it| it.flatten().collect())
                .unwrap_or_default()
        };
        for (etype, calls) in hist_rows {
            if calls <= 0 {
                continue;
            }
            has_unmetered_history = true;
            let area = crate::summarizer::map_entity_to_utility_area(&etype).to_string();
            let entry = by_area.entry(area.clone()).or_insert_with(|| UtilityAreaUsage {
                label: crate::summarizer::utility_area_label(&area).to_string(),
                area,
                ..Default::default()
            });
            entry.calls += calls;
        }
    }

    let mut areas: Vec<UtilityAreaUsage> = by_area.into_values().collect();
    let total_calls: i64 = areas.iter().map(|a| a.calls).sum();
    let total_input_tokens: i64 = areas.iter().map(|a| a.input_tokens).sum();
    let total_cache_read_tokens: i64 = areas.iter().map(|a| a.cache_read_tokens).sum();
    let total_cache_write_tokens: i64 = cache_write_by_area.values().sum();
    let total_output_tokens: i64 = areas.iter().map(|a| a.output_tokens).sum();
    let total_tokens: i64 = total_input_tokens + total_cache_read_tokens + total_output_tokens;
    let total_cost_usd: f64 = areas.iter().map(|a| a.cost_usd).sum();
    let tot_denom = total_input_tokens + total_cache_read_tokens + total_cache_write_tokens;
    let overall_cache_hit_pct = if tot_denom > 0 {
        Some((((total_cache_read_tokens as f64 / tot_denom as f64) * 1000.0).round()) / 10.0)
    } else {
        None
    };

    // Share by cost when fully metered with non-zero cost, else by call count so unmetered history stays honest.
    let share_by_cost = !has_unmetered_history && total_cost_usd > 0.0;
    for a in &mut areas {
        let cw = cache_write_by_area.get(&a.area).copied().unwrap_or(0);
        let denom = a.input_tokens + a.cache_read_tokens + cw;
        a.cache_hit_pct = if denom > 0 {
            Some((((a.cache_read_tokens as f64 / denom as f64) * 1000.0).round()) / 10.0)
        } else {
            None
        };
        let raw_share = if share_by_cost {
            (a.cost_usd / total_cost_usd) * 100.0
        } else if total_calls > 0 {
            (a.calls as f64 / total_calls as f64) * 100.0
        } else {
            0.0
        };
        a.cost_usd = (a.cost_usd * 10000.0).round() / 10000.0;
        a.share_pct = (raw_share * 10.0).round() / 10.0;
    }
    areas.sort_by(|a, b| {
        b.share_pct
            .partial_cmp(&a.share_pct)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.calls.cmp(&a.calls))
            .then_with(|| a.area.cmp(&b.area))
    });

    Ok(UtilityUsageReport {
        window_hours,
        total_calls,
        total_tokens,
        total_input_tokens,
        total_cache_read_tokens,
        total_output_tokens,
        overall_cache_hit_pct,
        total_cost_usd: (total_cost_usd * 10000.0).round() / 10000.0,
        openrouter_deepseek_cost_usd: (openrouter_deepseek_cost_usd * 10000.0).round() / 10000.0,
        official_deepseek_cost_usd: (official_deepseek_cost_usd * 10000.0).round() / 10000.0,
        has_unmetered_history,
        areas,
    })
}

/// Build the 24h OpenRouter per-model cost/token/cache report + hourly rollups + latest `/api/v1/key`
/// & `/credits` snapshot.
pub fn compute_openrouter_usage_report(conn: &Connection, window_hours: u64) -> Result<OpenRouterUsageReport> {
    compute_openrouter_usage_report_at(conn, window_hours, Utc::now())
}

pub fn compute_openrouter_usage_report_at(
    conn: &Connection,
    window_hours: u64,
    now: DateTime<Utc>,
) -> Result<OpenRouterUsageReport> {
    let since = (now - ChronoDuration::hours(window_hours.max(1) as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut rep = OpenRouterUsageReport {
        window_hours,
        ..Default::default()
    };

    // A single read cursor makes the latest poll and the independent last known readings
    // coherent, even if a collector writes between dashboard snapshots.
    let mut stmt = conn.prepare(
        "SELECT fetched_at, usage_total_usd, usage_daily_usd, byok_total_usd, byok_daily_usd,
                byok_weekly_usd, byok_monthly_usd, credits_total_usd, credits_used_usd, raw_json
         FROM openrouter_hourly_snapshots
         WHERE hour_bucket IN (
            (SELECT hour_bucket FROM openrouter_hourly_snapshots ORDER BY hour_bucket DESC LIMIT 1),
            (SELECT hour_bucket FROM openrouter_hourly_snapshots
              WHERE usage_total_usd IS NOT NULL OR usage_daily_usd IS NOT NULL
                 OR byok_total_usd IS NOT NULL OR byok_daily_usd IS NOT NULL
                 OR byok_weekly_usd IS NOT NULL OR byok_monthly_usd IS NOT NULL
              ORDER BY hour_bucket DESC LIMIT 1),
            (SELECT hour_bucket FROM openrouter_hourly_snapshots
              WHERE credits_total_usd IS NOT NULL AND credits_used_usd IS NOT NULL
              ORDER BY hour_bucket DESC LIMIT 1)
         ) ORDER BY hour_bucket DESC",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let at: String = row.get(0)?;
        let raw: Option<String> = row.get(9)?;
        let data: serde_json::Value = raw.as_deref()
            .and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
        let values: Vec<Option<f64>> = (1..9).map(|i| row.get(i)).collect::<rusqlite::Result<_>>()?;
        let has_key = values[..6].iter().any(Option::is_some);
        let has_credits = values[6].is_some() && values[7].is_some();
        if rep.snapshot_at.is_none() {
            rep.snapshot_at = Some(at.clone());
            rep.key_refreshed = data.get("key_refreshed").and_then(|v| v.as_bool()).unwrap_or(has_key);
            rep.credits_refreshed = data.get("credits_refreshed").and_then(|v| v.as_bool()).unwrap_or(has_credits);
        }
        let observed_at = |name: &str| data.get(name).and_then(|v| v.as_str()).unwrap_or(&at).to_string();
        if has_key && rep.key_observed_at.is_none() {
            rep.key_observed_at = Some(observed_at("key_observed_at"));
            rep.key_usage_daily_usd = values[1];
            rep.byok_usage_daily_usd = values[3];
            rep.byok_usage_weekly_usd = values[4];
            rep.byok_usage_monthly_usd = values[5];
            rep.key_usage_weekly_usd = data.get("key").and_then(|k| k.get("usage_weekly"))
                .and_then(|x| x.as_f64()).filter(|n| n.is_finite());
        }
        if rep.credits_observed_at.is_none() {
            if let (Some(tot), Some(used)) = (values[6], values[7]) {
                rep.credits_observed_at = Some(observed_at("credits_observed_at"));
                rep.credits_remaining_usd = Some(((tot - used).max(0.0) * 100.0).round() / 100.0);
            }
        }
        if rep.key_observed_at.is_some() && rep.credits_observed_at.is_some() {
            break;
        }
    }
    drop(rows);
    drop(stmt);

    let mut by_model: BTreeMap<String, OpenRouterModelUsage> = BTreeMap::new();
    let mut by_hour: BTreeMap<String, OpenRouterHourlyBucket> = BTreeMap::new();

    if let Ok(mut stmt) = conn.prepare(
        "SELECT model,
                source,
                COALESCE(input_tokens, 0),
                COALESCE(cache_read_tokens, 0),
                COALESCE(cache_write_tokens, 0),
                COALESCE(output_tokens, 0),
                COALESCE(cost_usd, 0.0),
                substr(created_at, 1, 13) || ':00:00Z' AS hr
         FROM llm_utility_usage
         WHERE via_openrouter = 1 AND created_at >= ?1",
    ) {
        if let Ok(rows) = stmt.query_map(params![since], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, f64>(6)?,
                r.get::<_, String>(7)?,
            ))
        }) {
            for row in rows.flatten() {
                let (model, source, inp, cr, cw, out, stored_cost, hr) = row;
                // Bare non-slash DeepSeek aliases (e.g. `deepseek-flash`) belong to the direct
                // official DeepSeek API fallback, never OpenRouter.
                if is_bare_official_deepseek_model(&model) {
                    continue;
                }
                let eff_cost = if stored_cost > 0.0 {
                    stored_cost
                } else if inp + cr + cw + out > 0 {
                    token_cost_usd("openrouter", &model, None, inp, cr, cw, out)
                } else {
                    0.0
                };
                rep.total_24h_calls += 1;
                rep.total_24h_input_tokens += inp;
                rep.total_24h_cache_read_tokens += cr;
                rep.total_24h_cache_write_tokens += cw;
                rep.total_24h_output_tokens += out;
                rep.total_24h_cost_usd += eff_cost;

                let m_entry = by_model.entry(model.clone()).or_insert_with(|| OpenRouterModelUsage {
                    model,
                    ..Default::default()
                });
                let src_trim = source.trim();
                if !src_trim.is_empty() && !m_entry.sources.iter().any(|s| s == src_trim) {
                    m_entry.sources.push(src_trim.to_string());
                }
                m_entry.calls += 1;
                m_entry.input_tokens += inp;
                m_entry.cache_read_tokens += cr;
                m_entry.cache_write_tokens += cw;
                m_entry.output_tokens += out;
                m_entry.cost_usd += eff_cost;

                let h_entry = by_hour.entry(hr.clone()).or_insert_with(|| OpenRouterHourlyBucket {
                    hour: hr,
                    ..Default::default()
                });
                h_entry.calls += 1;
                h_entry.input_tokens += inp;
                h_entry.cache_read_tokens += cr;
                h_entry.output_tokens += out;
                h_entry.cost_usd += eff_cost;
            }
        }
    }

    rep.models = by_model
        .into_values()
        .map(|mut m| {
            m.sources.sort();
            let denom = m.input_tokens + m.cache_read_tokens + m.cache_write_tokens;
            m.cache_hit_pct = if denom > 0 {
                Some((((m.cache_read_tokens as f64 / denom as f64) * 1000.0).round()) / 10.0)
            } else {
                None
            };
            m.cost_usd = (m.cost_usd * 10000.0).round() / 10000.0;
            m
        })
        .collect();
    rep.models.sort_by(|a, b| {
        b.cost_usd
            .partial_cmp(&a.cost_usd)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.calls.cmp(&a.calls))
            .then_with(|| a.model.cmp(&b.model))
    });
    rep.total_24h_cost_usd = (rep.total_24h_cost_usd * 10000.0).round() / 10000.0;
    let tot_denom = rep.total_24h_input_tokens
        + rep.total_24h_cache_read_tokens
        + rep.total_24h_cache_write_tokens;
    if tot_denom > 0 {
        rep.overall_cache_hit_pct = Some(
            (((rep.total_24h_cache_read_tokens as f64 / tot_denom as f64) * 1000.0).round()) / 10.0,
        );
    }

    rep.hourly = by_hour
        .into_values()
        .map(|mut h| {
            h.cost_usd = (h.cost_usd * 10000.0).round() / 10000.0;
            h
        })
        .collect();

    Ok(rep)
}

#[derive(Debug, Clone)]
struct EmpiricalRate {
    tokens_per_pct: f64,
    usd_per_pct: f64,
    net_pct_drop: f64,
    sample_hours: f64,
}

#[derive(Debug, Clone)]
struct PoolAccountInput {
    weight: f64,
    remaining_pct: f64,
    reset_hours: Option<f64>,
}

#[derive(Debug)]
struct PoolThrottleDecision {
    routing_status: String,
    routing_weight: f64,
    routing_reason: String,
    pacing: PoolPacingSummary,
}

/// Reactive multi-horizon burn velocity (per hr):
/// 45% last 30m + 35% last 3h + 20% last 24h.
/// Keeps all three windows in the weighted average (including zeros) so both sudden bursts
/// and sudden cool-downs register within minutes instead of sticking to yesterday's 24h mean.
fn blended_rate_per_hr(v_30m: f64, v_3h: f64, v_24h: f64) -> f64 {
    let r30 = v_30m.max(0.0) * 2.0; // per 0.5h -> per hr
    let r3 = v_3h.max(0.0) / 3.0;
    let r24 = v_24h.max(0.0) / 24.0;
    0.45 * r30 + 0.35 * r3 + 0.20 * r24
}

fn blended_tokens_per_hr(tokens_30m: i64, tokens_3h: i64, tokens_24h: i64) -> f64 {
    blended_rate_per_hr(
        tokens_30m.max(0) as f64,
        tokens_3h.max(0) as f64,
        tokens_24h.max(0) as f64,
    )
}

#[derive(Debug, Clone)]
struct EdfPoolSimulation {
    min_margin_pct: f64,
    next_reset_waste_pct: f64,
    total_cycle_unused_pct: f64,
    breach_hours: Option<f64>,
    depletion_hours: Option<f64>,
    surplus_reset_hours: Option<f64>,
    bottleneck_reset_hours: Option<f64>,
}

/// Simulate draining a multi-account staggered-reset pool at constant burn rate `rate_pct_per_hr`
/// (in active-account-equivalent %/hr) using Earliest-Deadline-First (burn the soonest-resetting
/// account first so expiring quota is consumed before reset).
fn simulate_edf_pool_detail(
    entries: &[PoolAccountInput],
    rate_pct_per_hr: f64,
    reserve_pct: f64,
) -> EdfPoolSimulation {
    let total_weight: f64 = entries.iter().map(|e| e.weight.max(0.0)).sum();
    let norm_weight = if total_weight > 0.0 { total_weight } else { 1.0 };

    let mut bal: Vec<f64> = entries
        .iter()
        .map(|e| (e.remaining_pct - reserve_pct).max(0.0) * e.weight)
        .collect();
    let mut raw_bal: Vec<f64> = entries
        .iter()
        .map(|e| e.remaining_pct.clamp(0.0, 100.0) * e.weight)
        .collect();
    let mut deadlines: Vec<f64> = entries
        .iter()
        .map(|e| e.reset_hours.unwrap_or(168.0).clamp(0.1, 168.0))
        .collect();
    let mut raw_deadlines = deadlines.clone();
    let mut events: Vec<(usize, f64)> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, e)| e.reset_hours.map(|r| (i, r.clamp(0.1, 168.0))))
        .collect();
    events.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

    let rate = rate_pct_per_hr.max(0.0);
    if events.is_empty() {
        let total_usable: f64 = bal.iter().sum();
        let total_raw: f64 = raw_bal.iter().sum();
        let depletion_hours = if total_raw <= 0.0 {
            Some(0.0)
        } else if rate > 0.0 {
            Some(total_raw / rate)
        } else {
            None
        };
        let breach_hours = if total_usable <= 0.0 {
            Some(0.0)
        } else if rate > 0.0 {
            Some(total_usable / rate)
        } else {
            None
        };
        return EdfPoolSimulation {
            min_margin_pct: total_usable,
            next_reset_waste_pct: 0.0,
            total_cycle_unused_pct: (total_raw / norm_weight).clamp(0.0, 100.0),
            breach_hours,
            depletion_hours,
            surplus_reset_hours: None,
            bottleneck_reset_hours: None,
        };
    }

    let initial_raw_sum: f64 = raw_bal.iter().sum();
    let mut t = 0.0;
    let mut min_margin = f64::INFINITY;
    let mut next_reset_waste = 0.0;
    let mut breach_hours: Option<f64> = if bal.iter().sum::<f64>() <= 0.0 {
        Some(0.0)
    } else {
        None
    };
    let mut depletion_hours: Option<f64> = if initial_raw_sum <= 0.0 {
        Some(0.0)
    } else {
        None
    };
    let mut bottleneck_reset_hours: Option<f64> = None;
    let mut last_waste_reset_hours: Option<f64> = None;
    let mut cycle_unused_sum = 0.0;
    let mut dated_seen = vec![false; entries.len()];

    for (ev_idx, &(acc_idx, r_k)) in events.iter().enumerate() {
        let dt = (r_k - t).max(0.0);

        // 1. Reserve-aware EDF drain (tracks min_margin, breach_hours, expiring waste).
        let avail_usable: f64 = bal.iter().sum();
        let mut rem_need = rate * dt;
        if breach_hours.is_none() && rate > 0.0 && rem_need > avail_usable {
            breach_hours = Some((t + avail_usable / rate).max(0.0));
        }
        let mut order: Vec<usize> = (0..bal.len()).collect();
        order.sort_by(|&a, &b| {
            deadlines[a]
                .partial_cmp(&deadlines[b])
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        for i in order {
            if rem_need <= 0.0 {
                break;
            }
            let take = bal[i].min(rem_need);
            bal[i] -= take;
            rem_need -= take;
        }
        let slack = if rem_need > 0.0 {
            -rem_need
        } else {
            bal.iter().sum()
        };
        if slack < min_margin {
            min_margin = slack;
            bottleneck_reset_hours = Some(r_k);
        }
        let waste_here = bal[acc_idx].max(0.0);
        if ev_idx == 0 {
            next_reset_waste = waste_here;
        }
        if waste_here > 0.5 {
            last_waste_reset_hours = Some(r_k);
        }
        cycle_unused_sum += waste_here;
        dated_seen[acc_idx] = true;

        // 2. Raw 0%-depletion EDF drain (tracks exact time all accounts hit 0%).
        let avail_raw: f64 = raw_bal.iter().sum();
        let mut raw_need = rate * dt;
        if depletion_hours.is_none() && rate > 0.0 && raw_need > avail_raw {
            depletion_hours = Some((t + avail_raw / rate).max(0.0));
        }
        let mut raw_order: Vec<usize> = (0..raw_bal.len()).collect();
        raw_order.sort_by(|&a, &b| {
            raw_deadlines[a]
                .partial_cmp(&raw_deadlines[b])
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        for i in raw_order {
            if raw_need <= 0.0 {
                break;
            }
            let take = raw_bal[i].min(raw_need);
            raw_bal[i] -= take;
            raw_need -= take;
        }

        // Account `acc_idx` resets at `r_k`: leftover expires, fresh capacity enters.
        bal[acc_idx] = (100.0 - reserve_pct).max(0.0) * entries[acc_idx].weight;
        deadlines[acc_idx] = r_k + 168.0;
        raw_bal[acc_idx] = 100.0 * entries[acc_idx].weight;
        raw_deadlines[acc_idx] = r_k + 168.0;
        t = r_k;
    }

    for i in 0..entries.len() {
        if !dated_seen[i] {
            cycle_unused_sum += bal[i].max(0.0);
        }
    }

    let final_min_margin = if min_margin.is_finite() { min_margin } else { 0.0 };
    let final_breach = if final_min_margin < 0.0 {
        breach_hours
    } else {
        None
    };
    let pool_depletion_hours = depletion_hours.or_else(|| {
        if rate > 0.0 {
            Some(initial_raw_sum / rate)
        } else {
            None
        }
    });
    let surplus_reset_hours = last_waste_reset_hours.or_else(|| events.last().map(|&(_, r)| r));
    // Pool-normalized remaining % across current cycles: `reserve_pct + expiring_waste / norm_weight`
    // so `proj_unused >= reserve_pct` always holds whenever `min_margin >= 0` (even when one
    // standby account already sits below `reserve_pct` with 0% usable waste).
    let total_cycle_unused_pct = if final_min_margin >= 0.0 {
        (reserve_pct + cycle_unused_sum / norm_weight).clamp(reserve_pct, 100.0)
    } else {
        (reserve_pct + final_min_margin).clamp(0.0, reserve_pct)
    };

    EdfPoolSimulation {
        min_margin_pct: final_min_margin,
        next_reset_waste_pct: next_reset_waste,
        total_cycle_unused_pct,
        breach_hours: final_breach,
        depletion_hours: pool_depletion_hours,
        surplus_reset_hours,
        bottleneck_reset_hours,
    }
}

/// Returns `(min_margin_pct, next_reset_waste_pct)` from `simulate_edf_pool_detail`.
fn simulate_edf_pool(
    entries: &[PoolAccountInput],
    rate_pct_per_hr: f64,
    reserve_pct: f64,
) -> (f64, f64) {
    let sim = simulate_edf_pool_detail(entries, rate_pct_per_hr, reserve_pct);
    (sim.min_margin_pct, sim.next_reset_waste_pct)
}

fn fmt_proj_local_dt(dt: DateTime<Utc>, now: DateTime<Utc>) -> String {
    if (dt - now).num_seconds() <= 60 {
        return "now".to_string();
    }
    dt.with_timezone(&Local).format("%b %-d %H:%M").to_string()
}

/// Binary-search the exact maximum constant burn rate `R_safe` (%/hr) that keeps the staggered
/// multi-account pool >= `reserve_pct` before every upcoming reset checkpoint.
fn compute_edf_sustainable_rate(entries: &[PoolAccountInput], reserve_pct: f64) -> Option<f64> {
    let min_reset = entries
        .iter()
        .filter_map(|e| e.reset_hours)
        .map(|h| h.clamp(0.1, 168.0))
        .fold(f64::INFINITY, f64::min);
    if !min_reset.is_finite() {
        return None;
    }
    let total_usable: f64 = entries
        .iter()
        .map(|e| (e.remaining_pct - reserve_pct).max(0.0) * e.weight)
        .sum();
    if total_usable <= 0.0 {
        return Some(0.0);
    }
    let mut lo = 0.0;
    let mut hi = (total_usable / min_reset).max(0.01) * 1.05;
    for _ in 0..28 {
        let mid = 0.5 * (lo + hi);
        let (margin, _) = simulate_edf_pool(entries, mid, reserve_pct);
        if margin >= 0.0 {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    Some(lo)
}

/// Minimum constant burn rate needed so zero usable quota above `reserve_pct` expires unused at
/// any account's upcoming reset deadline.
fn compute_edf_clearing_rate(entries: &[PoolAccountInput], reserve_pct: f64) -> Option<f64> {
    let mut dated: Vec<(f64, f64)> = entries
        .iter()
        .filter_map(|e| {
            e.reset_hours.map(|r| {
                (
                    r.clamp(0.1, 168.0),
                    (e.remaining_pct - reserve_pct).max(0.0) * e.weight,
                )
            })
        })
        .collect();
    if dated.is_empty() {
        return None;
    }
    dated.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    let mut cum_usable = 0.0;
    let mut max_rate = 0.0f64;
    for (r_k, u_k) in dated {
        cum_usable += u_k;
        max_rate = max_rate.max(cum_usable / r_k);
    }
    Some(max_rate)
}

#[allow(clippy::too_many_arguments)]
fn evaluate_pool_pacing_and_throttle(
    accounts: &[AccountRecord],
    active_acc: Option<&AccountRecord>,
    active_eff_rem: Option<f64>,
    active_exhausted: bool,
    standby_ready: &[&AccountRecord],
    standby_above_floor: bool,
    active_emp: Option<&EmpiricalRate>,
    peer_tok_30m: i64,
    peer_tok_3h: i64,
    peer_tok_24h: i64,
    peer_usd_30m: f64,
    peer_usd_3h: f64,
    peer_usd_24h: f64,
    target_reserve: f64,
    hard_floor: f64,
    fallback_moderate_below: f64,
    failover_below: f64,
    pace_mult: f64,
    now: DateTime<Utc>,
) -> PoolThrottleDecision {
    let active_id = active_acc
        .map(|a| a.account_id.as_str())
        .unwrap_or("default");
    let base_plan = active_acc
        .map(|a| a.plan_usd)
        .filter(|&p| p > 0.0)
        .unwrap_or(200.0);

    // Build normalized pool entries across ALL accounts for this vendor peer.
    let mut entries = Vec::new();
    let mut total_weight = 0.0;
    for a in accounts {
        let w = if a.plan_usd > 0.0 { a.plan_usd / base_plan } else { 1.0 };
        total_weight += w;
        let w_past = weekly_past_reset(a, now);
        let reset_hours = if w_past {
            Some(168.0)
        } else {
            a.weekly_resets_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| (dt.with_timezone(&Utc) - now).num_seconds() as f64 / 3600.0)
                .filter(|&h| h > 0.05)
                .map(|h| h.min(168.0))
        };
        let remaining_pct = if w_past {
            100.0
        } else if a.exhausted && !account_past_reset(a, now) {
            0.0
        } else if let Some(w_rem) = a.weekly_remaining_pct {
            w_rem.clamp(0.0, 100.0)
        } else if !a.is_active && is_standby_available(a, failover_below, now) {
            100.0 // unchecked standby assumed full
        } else if let Some(r) = effective_remaining(a, now) {
            r.clamp(0.0, 100.0)
        } else {
            continue;
        };
        entries.push(PoolAccountInput {
            weight: w,
            remaining_pct,
            reset_hours,
        });
    }
    if total_weight <= 0.0 {
        total_weight = 1.0;
    }

    let pool_usable: f64 = entries
        .iter()
        .map(|e| (e.remaining_pct - target_reserve).max(0.0) * e.weight)
        .sum();
    let next_reset_hours = entries
        .iter()
        .filter_map(|e| e.reset_hours)
        .fold(f64::INFINITY, f64::min);
    let next_reset_hours = next_reset_hours.is_finite().then_some(next_reset_hours);

    let r_safe = compute_edf_sustainable_rate(&entries, target_reserve);
    let r_clear = compute_edf_clearing_rate(&entries, target_reserve);
    let steady_rate = total_weight * (100.0 - target_reserve).max(0.0) / 168.0;
    let r_target = match (r_safe, r_clear) {
        (Some(safe), Some(clear)) => Some(clear.max(steady_rate).min(safe) * pace_mult),
        (Some(safe), None) => Some(steady_rate.min(safe) * pace_mult),
        _ => None,
    };

    // Estimate live burn rate (%/hr) and confidence [0, 1].
    // Prefer API-equivalent USD (`usd_per_hr / usd_per_pct`) over raw token counts so quota
    // velocity tracks real input/cache/output dollar cost rather than cache-read volume.
    let blended_usd_hr = blended_rate_per_hr(peer_usd_30m, peer_usd_3h, peer_usd_24h);
    let blended_tok_hr = blended_tokens_per_hr(peer_tok_30m, peer_tok_3h, peer_tok_24h);
    let (actual_rate, raw_cal_conf, raw_span_conf) = if let Some(emp) = active_emp {
        let cal = (emp.net_pct_drop / 8.0).clamp(0.0, 1.0);
        let span = (emp.sample_hours / 12.0).clamp(0.15, 1.0);
        if blended_usd_hr > 0.0 && emp.usd_per_pct > 0.0 {
            (Some(blended_usd_hr / emp.usd_per_pct), cal, span)
        } else if blended_tok_hr > 0.0 && emp.tokens_per_pct > 0.0 {
            (Some(blended_tok_hr / emp.tokens_per_pct), cal, span)
        } else if peer_tok_30m == 0 && peer_tok_3h == 0 && peer_tok_24h == 0 && blended_usd_hr <= 0.0 {
            (Some(0.0), cal, span)
        } else if emp.sample_hours >= 1.0 && emp.net_pct_drop >= 1.0 {
            (Some(emp.net_pct_drop / emp.sample_hours), cal * 0.75, span)
        } else {
            (None, 0.0, 0.0)
        }
    } else {
        (None, 0.0, 0.0)
    };

    let target_usd_hr = match (r_target, active_emp) {
        (Some(tgt), Some(emp)) if emp.usd_per_pct > 0.0 => Some(tgt * emp.usd_per_pct),
        _ => None,
    };
    let actual_usd_hr = if blended_usd_hr > 0.0 || active_emp.is_some_and(|e| e.usd_per_pct > 0.0) {
        Some(blended_usd_hr)
    } else {
        None
    };

    let urgency_factor = next_reset_hours
        .map(|h| 1.0 - (h / 168.0).clamp(0.0, 1.0) * 0.45)
        .unwrap_or(0.65);
    let confidence = if actual_rate.is_some() {
        (raw_cal_conf * raw_span_conf * urgency_factor).clamp(0.0, 1.0)
    } else {
        0.0
    };

    let sim_opt = match (actual_rate, next_reset_hours) {
        (Some(rate), Some(_)) => Some(simulate_edf_pool_detail(&entries, rate, target_reserve)),
        (Some(rate), None) if rate > 0.0 && !entries.is_empty() => {
            Some(simulate_edf_pool_detail(&entries, rate, target_reserve))
        }
        _ => None,
    };
    let (
        proj_min_rem,
        proj_unused,
        proj_excess,
        proj_waste,
        proj_breach_dt,
        proj_surplus_dt,
        pool_runway_hours,
        pool_runway_reset_hours,
    ) = match sim_opt {
        Some(ref sim) if next_reset_hours.is_some() => {
            let breach_dt = sim
                .breach_hours
                .map(|h| now + ChronoDuration::seconds((h * 3600.0).round() as i64));
            let surplus_dt = if sim.min_margin_pct >= 0.0 {
                sim.surplus_reset_hours
                    .map(|h| now + ChronoDuration::seconds((h * 3600.0).round() as i64))
            } else {
                None
            };
            (
                Some((target_reserve + sim.min_margin_pct).clamp(0.0, 100.0)),
                Some(sim.total_cycle_unused_pct.clamp(0.0, 100.0)),
                Some(sim.min_margin_pct.clamp(-200.0, 200.0)),
                Some(sim.next_reset_waste_pct.max(0.0)),
                breach_dt,
                surplus_dt,
                sim.depletion_hours,
                sim.bottleneck_reset_hours.or(next_reset_hours),
            )
        }
        Some(ref sim) => (None, None, None, None, None, None, sim.depletion_hours, None),
        None => (None, None, None, None, None, None, None, next_reset_hours),
    };
    let proj_breach_at = proj_breach_dt
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    let proj_surplus_reset_at = proj_surplus_dt
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));

    let pool_avg_rem = if entries.len() > 1 && total_weight > 0.0 {
        let sum: f64 = entries.iter().map(|e| e.remaining_pct * e.weight).sum();
        Some(sum / total_weight)
    } else {
        None
    };

    let r2 = |v: f64| (v * 100.0).round() / 100.0;
    let r1 = |v: f64| (v * 10.0).round() / 10.0;

    let make_pacing = |mode: &str| PoolPacingSummary {
        target_reserve_pct: r1(target_reserve),
        pace_multiplier: r2(pace_mult),
        next_reset_hours: next_reset_hours.map(r1),
        pool_usable_above_reserve_pct: r1(pool_usable),
        sustainable_rate_pct_per_hr: r_safe.map(r2),
        clearing_rate_pct_per_hr: r_clear.map(r2),
        target_rate_pct_per_hr: r_target.map(r2),
        actual_rate_pct_per_hr: actual_rate.map(r2),
        target_usd_per_hr: target_usd_hr.map(r2),
        actual_usd_per_hr: actual_usd_hr.map(r2),
        confidence: r2(confidence),
        projected_min_remaining_pct: proj_min_rem.map(r1),
        projected_unused_pct: proj_unused.map(r1),
        projected_excess_above_reserve_pct: proj_excess.map(r1),
        projected_waste_at_next_reset_pct: proj_waste.map(r1),
        projected_breach_at: proj_breach_at.clone(),
        projected_surplus_reset_at: proj_surplus_reset_at.clone(),
        pool_runway_hours: pool_runway_hours.map(r1),
        pool_runway_reset_hours: pool_runway_reset_hours.map(r1),
        pool_pace_delta_pct: None,
        throttle_mode: mode.to_string(),
    };

    // 1. Exhausted / immediate failover checks
    if active_exhausted {
        if !standby_ready.is_empty() {
            return PoolThrottleDecision {
                routing_status: "FAILOVER_READY".to_string(),
                routing_weight: 1.0,
                routing_reason: format!(
                    "{} exhausted; {} standby account(s) ready ({})",
                    active_id,
                    standby_ready.len(),
                    standby_ready
                        .iter()
                        .map(|a| a.account_id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                pacing: make_pacing("failover_ready"),
            };
        }
        return PoolThrottleDecision {
            routing_status: "EXHAUSTED".to_string(),
            routing_weight: 0.0,
            routing_reason: "active quota exhausted and no standby account above reserve; wait for reset or run `peerswarm account recheck`"
                .to_string(),
            pacing: make_pacing("exhausted"),
        };
    }

    let Some(rem) = active_eff_rem else {
        return PoolThrottleDecision {
            routing_status: "FULL".to_string(),
            routing_weight: 1.0,
            routing_reason: format!("{} awaiting first /usage probe", active_id),
            pacing: make_pacing("none"),
        };
    };

    if rem <= failover_below && !standby_ready.is_empty() {
        return PoolThrottleDecision {
            routing_status: "FAILOVER_READY".to_string(),
            routing_weight: 1.0,
            routing_reason: format!(
                "{} at {:.1}% left; auto-failover queued to {}",
                active_id, rem, standby_ready[0].account_id
            ),
            pacing: make_pacing("failover_ready"),
        };
    }

    // 2. Hard 5% floor (on the LAST available account, or active 5-hour window <= 5%)
    let active_5h_below_floor = active_acc
        .filter(|a| !five_hour_past_reset(a, now))
        .and_then(|a| a.five_hour_remaining_pct)
        .is_some_and(|h| h <= hard_floor);
    if (!standby_above_floor && rem <= hard_floor) || (standby_ready.is_empty() && active_5h_below_floor) {
        return PoolThrottleDecision {
            routing_status: "CONSERVE".to_string(),
            routing_weight: 0.25,
            routing_reason: format!(
                "last available account {} at {:.1}% <= {:.0}% hard floor",
                active_id, rem, hard_floor
            ),
            pacing: make_pacing("hard_floor"),
        };
    }

    // 3. Predictive confidence-scaled throttle (aligned with target_reserve_pct ~5% at reset)
    let pool_label = match pool_avg_rem {
        Some(avg) => format!("pool {:.1}%", avg),
        None => format!("{} {:.1}%", active_id, rem),
    };
    if let (Some(tgt), Some(safe), Some(_next_h)) = (r_target, r_safe, next_reset_hours) {
        if let (Some(act), Some(excess)) = (actual_rate, proj_excess) {
            let proj_clause = if excess >= 0.0 {
                let unused_val = proj_unused.or(proj_min_rem).unwrap_or(rem);
                let at_str = proj_surplus_dt
                    .map(|dt| format!(" @ {}", fmt_proj_local_dt(dt, now)))
                    .unwrap_or_default();
                format!("proj {:.1}% >= {:.0}%{}", unused_val, target_reserve, at_str)
            } else {
                let min_val = proj_min_rem.unwrap_or(0.0);
                let at_str = proj_breach_dt
                    .map(|dt| format!(" @ {}", fmt_proj_local_dt(dt, now)))
                    .unwrap_or_default();
                format!("proj {:.1}% < {:.0}%{}", min_val, target_reserve, at_str)
            };
            if excess >= 0.0 || act <= tgt {
                return PoolThrottleDecision {
                    routing_status: "FULL".to_string(),
                    routing_weight: 1.0,
                    routing_reason: format!(
                        "{} — {} (burn {:.2} vs {:.2}%/h target)",
                        pool_label, proj_clause, act, tgt
                    ),
                    pacing: make_pacing("none"),
                };
            }
            // Projected to drop below `target_reserve` before next reset: scale weight by deficit & confidence.
            let ideal_ratio = if act > 0.0 {
                (tgt / act).clamp(0.25, 1.0)
            } else {
                1.0
            };
            let scaled = r2((1.0 - confidence * (1.0 - ideal_ratio)).clamp(0.25, 1.0));
            // Deadband: tiny over-burn or very low confidence stays FULL.
            let minor_blip = scaled > 0.90 || (act <= tgt * 1.15 && excess >= -3.0);
            if minor_blip {
                return PoolThrottleDecision {
                    routing_status: "FULL".to_string(),
                    routing_weight: 1.0,
                    routing_reason: format!(
                        "{} — {} (burn {:.2} vs {:.2}%/h target, conf {:.0}%)",
                        pool_label,
                        proj_clause,
                        act,
                        tgt,
                        confidence * 100.0
                    ),
                    pacing: make_pacing("none"),
                };
            }
            let status = if scaled <= 0.35 { "CONSERVE" } else { "MODERATE" };
            return PoolThrottleDecision {
                routing_status: status.to_string(),
                routing_weight: scaled,
                routing_reason: format!(
                    "{} (burn {:.2} vs {:.2}%/h target; conf {:.0}%, w={:.2})",
                    proj_clause,
                    act,
                    tgt,
                    confidence * 100.0,
                    scaled
                ),
                pacing: make_pacing("predictive"),
            };
        }

        // Known reset horizon, but no empirical token burn rate yet:
        // compare sustainable pool rate `R_safe` against steady-state rate `steady_rate * pace_mult`.
        if standby_above_floor && safe >= steady_rate * 0.75 {
            return PoolThrottleDecision {
                routing_status: "FULL".to_string(),
                routing_weight: 1.0,
                routing_reason: format!(
                    "{}; standby account available (pool sustainable {:.2}%/h)",
                    pool_label, safe
                ),
                pacing: make_pacing("none"),
            };
        }
        let steady_target = steady_rate * pace_mult;
        if safe >= steady_target || (standby_above_floor && rem > hard_floor) {
            return PoolThrottleDecision {
                routing_status: "FULL".to_string(),
                routing_weight: 1.0,
                routing_reason: format!(
                    "{} healthy (sustainable {:.2} vs {:.2}%/h steady)",
                    pool_label, safe, steady_target
                ),
                pacing: make_pacing("none"),
            };
        }
        let ratio = if steady_target > 0.0 {
            (safe / steady_target).clamp(0.25, 1.0)
        } else {
            1.0
        };
        let prior_conf = 0.67;
        let scaled = r2((1.0 - prior_conf * (1.0 - ratio)).clamp(0.25, 1.0));
        if ratio >= 0.80 || scaled > 0.85 {
            return PoolThrottleDecision {
                routing_status: "FULL".to_string(),
                routing_weight: 1.0,
                routing_reason: format!(
                    "{} (sustainable {:.2}%/h)",
                    pool_label, safe
                ),
                pacing: make_pacing("none"),
            };
        }
        let status = if scaled <= 0.35 { "CONSERVE" } else { "MODERATE" };
        return PoolThrottleDecision {
            routing_status: status.to_string(),
            routing_weight: scaled,
            routing_reason: format!(
                "behind pace for {:.0}% reserve (sustainable {:.2} vs {:.2}%/h steady, w={:.2})",
                target_reserve, safe, steady_target, scaled
            ),
            pacing: make_pacing("predictive"),
        };
    }

    // 4. Fallback when NO reset horizon is known (undated accounts / synthetic fixtures)
    if standby_above_floor {
        PoolThrottleDecision {
            routing_status: "FULL".to_string(),
            routing_weight: 1.0,
            routing_reason: format!(
                "{} at {:.1}% left; standby account available (no throttling needed)",
                active_id, rem
            ),
            pacing: make_pacing("none"),
        }
    } else if rem <= fallback_moderate_below {
        PoolThrottleDecision {
            routing_status: "MODERATE".to_string(),
            routing_weight: 0.5,
            routing_reason: format!(
                "last available account {} at {:.1}% <= {:.0}% fallback threshold (reset time unknown)",
                active_id, rem, fallback_moderate_below
            ),
            pacing: make_pacing("predictive"),
        }
    } else {
        PoolThrottleDecision {
            routing_status: "FULL".to_string(),
            routing_weight: 1.0,
            routing_reason: format!("{} healthy at {:.1}% remaining", active_id, rem),
            pacing: make_pacing("none"),
        }
    }
}

fn weekly_past_reset(acc: &AccountRecord, now: DateTime<Utc>) -> bool {
    acc.weekly_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| now >= dt.with_timezone(&Utc))
        .unwrap_or(false)
}

fn five_hour_past_reset(acc: &AccountRecord, now: DateTime<Utc>) -> bool {
    acc.five_hour_resets_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| now >= dt.with_timezone(&Utc))
        .unwrap_or(false)
}

pub fn account_past_reset(acc: &AccountRecord, now: DateTime<Utc>) -> bool {
    if weekly_past_reset(acc, now) {
        return true;
    }
    // Only treat a passed 5-hour reset as unlocking an exhausted 5-hour window;
    // never discard a healthy/low weekly reading just because the 5h window rolled over (#152).
    if acc.exhausted
        && five_hour_past_reset(acc, now)
        && acc.weekly_remaining_pct.map(|w| w > 2.0).unwrap_or(true)
    {
        return true;
    }
    false
}

pub fn effective_remaining(acc: &AccountRecord, now: DateTime<Utc>) -> Option<f64> {
    if weekly_past_reset(acc, now) {
        return None; // stale weekly reading from prior cycle; needs fresh check
    }
    let weekly = acc.weekly_remaining_pct;
    let five_hour = if five_hour_past_reset(acc, now) {
        None // 5h window rolled over; retain still-valid weekly reading (#152)
    } else {
        acc.five_hour_remaining_pct
    };
    match (weekly, five_hour) {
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

/// Split a `created_at >= since` window into whole rollup hours and one raw partial hour (#531).
///
/// Returns `(first_hour, next_hour)`: `first_hour` is `since[..13]` ("YYYY-MM-DDTHH") and `next_hour` is the same
/// string with its last byte raised by one. Every `created_at` that compares `>= since` (SQLite BINARY, byte order) is
/// either in a rollup row with `hour > first_hour`, or a raw row with `since <= created_at < next_hour`; nothing else
/// compares `>= since`. That is plain string order, so it holds for any stored format (fractional seconds, offsets,
/// short strings), and the rollup's hours after `first_hour` include the current and any later hour. `None` (fall back
/// to raw rows only) when `since` is too short or its 13th byte can't be raised.
pub(crate) fn rollup_hour_bounds(since: &str) -> Option<(String, String)> {
    let first = since.as_bytes().get(..13)?;
    if !first.is_ascii() {
        return None;
    }
    let last = *first.last()?;
    if last >= 0x7f {
        return None;
    }
    let mut next = first.to_vec();
    *next.last_mut()? = last + 1;
    Some((String::from_utf8(first.to_vec()).ok()?, String::from_utf8(next).ok()?))
}

fn sum_tokens(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    since_iso: &str,
    subagent_only: bool,
) -> Result<i64> {
    let sub = if subagent_only { " AND is_subagent = 1" } else { "" };
    let val: i64 = match rollup_hour_bounds(since_iso) {
        Some((first_hour, next_hour)) => {
            let sql = format!(
                "SELECT COALESCE(SUM(t), 0) FROM (
                     SELECT input_tokens + cache_read_tokens + cache_write_tokens + output_tokens AS t
                     FROM token_rollup_hourly
                     WHERE peer_id = ?1 AND account_id = ?2 AND hour > ?4{sub}
                     UNION ALL
                     SELECT input_tokens + cache_read_tokens + cache_write_tokens + output_tokens
                     FROM token_deltas
                     WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3 AND created_at < ?5{sub})"
            );
            conn.query_row(&sql, params![peer_id, account_id, since_iso, first_hour, next_hour], |r| r.get(0))?
        }
        None => {
            let sql = format!(
                "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), 0)
                 FROM token_deltas
                 WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3{sub}"
            );
            conn.query_row(&sql, params![peer_id, account_id, since_iso], |r| r.get(0))?
        }
    };
    Ok(val)
}

fn sum_usd(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    since_iso: &str,
    peer_default_model: Option<&str>,
) -> Result<f64> {
    let mut total = 0.0;
    for (model, inp, cr, cw, out) in token_sums_by_model(conn, peer_id, account_id, since_iso)? {
        total += token_cost_usd(peer_id, &model, peer_default_model, inp, cr, cw, out);
    }
    Ok(total)
}

/// Per-model `(model, input, cache_read, cache_write, output)` token sums of one account's `token_deltas` rows with
/// `created_at >= since_iso`, in model order. Whole hours come from `token_rollup_hourly` (see [`rollup_hour_bounds`]).
fn token_sums_by_model(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    since_iso: &str,
) -> Result<Vec<(String, i64, i64, i64, i64)>> {
    let map = |r: &rusqlite::Row<'_>| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, i64>(3)?,
            r.get::<_, i64>(4)?,
        ))
    };
    let rows = match rollup_hour_bounds(since_iso) {
        Some((first_hour, next_hour)) => {
            let mut stmt = conn.prepare(
                "SELECT model, SUM(i), SUM(cr), SUM(cw), SUM(o) FROM (
                     SELECT model, input_tokens AS i, cache_read_tokens AS cr,
                            cache_write_tokens AS cw, output_tokens AS o
                     FROM token_rollup_hourly
                     WHERE peer_id = ?1 AND account_id = ?2 AND hour > ?4
                     UNION ALL
                     SELECT model, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens
                     FROM token_deltas
                     WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3 AND created_at < ?5)
                 GROUP BY model ORDER BY model",
            )?;
            let rows = stmt
                .query_map(params![peer_id, account_id, since_iso, first_hour, next_hour], map)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        }
        None => {
            let mut stmt = conn.prepare(
                "SELECT model,
                        COALESCE(SUM(input_tokens), 0),
                        COALESCE(SUM(cache_read_tokens), 0),
                        COALESCE(SUM(cache_write_tokens), 0),
                        COALESCE(SUM(output_tokens), 0)
                 FROM token_deltas
                 WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3
                 GROUP BY model ORDER BY model",
            )?;
            let rows = stmt
                .query_map(params![peer_id, account_id, since_iso], map)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        }
    };
    Ok(rows)
}

fn sum_usd_between(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    start_iso: &str,
    end_iso: &str,
    peer_default_model: Option<&str>,
) -> Result<f64> {
    let mut stmt = conn.prepare(
        "SELECT model,
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(cache_read_tokens), 0),
                COALESCE(SUM(cache_write_tokens), 0),
                COALESCE(SUM(output_tokens), 0)
         FROM token_deltas
         WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3 AND created_at <= ?4
         GROUP BY model",
    )?;
    let mut total = 0.0;
    let rows = stmt.query_map(params![peer_id, account_id, start_iso, end_iso], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, i64>(3)?,
            r.get::<_, i64>(4)?,
        ))
    })?;
    for row in rows {
        let (model, inp, cr, cw, out) = row?;
        total += token_cost_usd(peer_id, &model, peer_default_model, inp, cr, cw, out);
    }
    Ok(total)
}

fn estimate_empirical_rate(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    peer_default_model: Option<&str>,
    now: DateTime<Utc>,
) -> Result<Option<EmpiricalRate>> {
    let since_7d = (now - ChronoDuration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(
        "SELECT weekly_remaining_pct, created_at, weekly_resets_at
         FROM usage_snapshots
         WHERE peer_id = ?1 AND account_id = ?2
           AND weekly_remaining_pct IS NOT NULL
           AND created_at >= ?3
         ORDER BY created_at ASC, id ASC",
    )?;
    let raw_rows: Vec<(f64, String, Option<String>)> = stmt
        .query_map(params![peer_id, account_id, since_7d], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .filter_map(|r| r.ok())
        .collect();
    if raw_rows.len() < 2 {
        return Ok(None);
    }

    let parse_ts = |s: &str| DateTime::parse_from_rfc3339(s).ok().map(|dt| dt.with_timezone(&Utc));
    let latest_reset = raw_rows
        .iter()
        .rev()
        .find_map(|(_, _, r)| r.as_deref().and_then(parse_ts));
    let same_reset = |r: Option<&str>| -> bool {
        match (latest_reset, r.and_then(parse_ts)) {
            (Some(lr), Some(cr)) => (lr - cr).num_seconds().abs() <= 6 * 3600,
            _ => true,
        }
    };

    // Keep rows matching the active reset cycle (within ±6h of latest `weekly_resets_at`, or rows
    // with no stored `weekly_resets_at` such as `status_bar` readings).
    let rows: Vec<&(f64, String, Option<String>)> = raw_rows
        .iter()
        .filter(|(_, _, r)| same_reset(r.as_deref()))
        .collect();
    if rows.len() < 2 {
        return Ok(None);
    }

    // Walk chronologically forward (`oldest -> newest`) to isolate the active weekly cycle and
    // reject out-of-order backfills / transient spikes (e.g., midnight JSONL backfills that share
    // the exact same `weekly_resets_at` while jumping upward above an already-reached minimum).
    let mut running_min = rows[0].0;
    let mut seen_current_reset = latest_reset.is_some()
        && rows[0].2.as_deref().and_then(parse_ts).is_some();
    let mut valid_indices: Vec<usize> = vec![0];

    for i in 1..rows.len() {
        let pct = rows[i].0;
        let has_matching_reset = latest_reset.is_some()
            && rows[i].2.as_deref().and_then(parse_ts).is_some();

        if pct > running_min + 5.0 {
            if seen_current_reset && has_matching_reset {
                // Already saw a lower remaining % inside THIS exact reset cycle -> stale backfill; skip.
                continue;
            }
            if !seen_current_reset && has_matching_reset {
                // First snapshot carrying the new reset cycle -> real weekly reset boundary.
                running_min = pct;
                seen_current_reset = true;
                valid_indices.clear();
                valid_indices.push(i);
                continue;
            }
            // No reset timestamp on this row: accept as a real weekly reset only if sustained
            // (not a 1-2 row glitch that immediately returns near `running_min`).
            let sustained = rows[i..]
                .iter()
                .take(3)
                .all(|r| r.0 > running_min + 3.0);
            if sustained {
                running_min = pct;
                valid_indices.clear();
                valid_indices.push(i);
            }
            continue;
        }
        if has_matching_reset {
            seen_current_reset = true;
        }
        if pct < running_min {
            running_min = pct;
        }
        valid_indices.push(i);
    }
    if valid_indices.len() < 2 {
        return Ok(None);
    }

    let latest_idx = *valid_indices.last().unwrap();
    let latest_pct = rows[latest_idx].0;
    let latest_ts = rows[latest_idx].1.clone();
    let mut peak_older_pct = latest_pct;
    let mut peak_ts = latest_ts.clone();
    for &idx in &valid_indices {
        if rows[idx].0 > peak_older_pct {
            peak_older_pct = rows[idx].0;
            peak_ts = rows[idx].1.clone();
        }
    }
    let net_pct_drop = peak_older_pct - latest_pct;
    if net_pct_drop < 1.0 {
        return Ok(None);
    }
    let sample_hours = match (
        DateTime::parse_from_rfc3339(&peak_ts).ok(),
        DateTime::parse_from_rfc3339(&latest_ts).ok(),
    ) {
        (Some(a), Some(b)) => ((b - a).num_seconds().max(60) as f64) / 3600.0,
        _ => 1.0,
    };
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
    let usd = sum_usd_between(conn, peer_id, account_id, &peak_ts, &latest_ts, peer_default_model)?;
    Ok(Some(EmpiricalRate {
        tokens_per_pct: (toks as f64 / net_pct_drop).round(),
        usd_per_pct: if usd > 0.0 { usd / net_pct_drop } else { 0.0 },
        net_pct_drop,
        sample_hours,
    }))
}

/// Empirically estimate tokens consumed per 1% of weekly quota across the full current weekly
/// cycle (up to 7 days back to the last weekly reset jump), using monotonic net drop
/// `peak_older_pct - latest_pct` so ±1% `status_bar` vs `jsonl` rounding jitter never inflates
/// or zeroes the rate (§9.1).
#[allow(dead_code)]
pub(crate) fn estimate_tokens_per_pct(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<Option<f64>> {
    Ok(estimate_empirical_rate(conn, peer_id, account_id, None, Utc::now())?.map(|e| e.tokens_per_pct))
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
           status = CASE WHEN subagents.status IN ('completed', 'failed') AND excluded.last_seen_at <= subagents.last_seen_at THEN subagents.status ELSE excluded.status END,
           last_seen_at = CASE WHEN excluded.last_seen_at > subagents.last_seen_at THEN excluded.last_seen_at ELSE subagents.last_seen_at END,
           ended_at = CASE
             WHEN excluded.status = 'running' AND excluded.last_seen_at > subagents.last_seen_at THEN NULL
             WHEN excluded.ended_at IS NOT NULL AND (subagents.ended_at IS NULL OR excluded.ended_at > subagents.ended_at) THEN excluded.ended_at
             ELSE subagents.ended_at
           END,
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
/// `list_subagents` with no peer filter: running rows first, then the rest, each newest first (#531). Two LIMITed arms
/// each read one index in order instead of sorting the whole table: the running arm the partial index
/// `idx_subagents_running`, the other arm `idx_subagents_seen` (last_seen_at DESC, status).
const LIST_SUBAGENTS_ALL_SQL: &str = "SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
        status, started_at, last_seen_at, ended_at, total_tokens, source_path
 FROM (
     SELECT * FROM (
         SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                status, started_at, last_seen_at, ended_at, total_tokens, source_path, 0 AS grp
         FROM subagents WHERE status = 'running'
         ORDER BY last_seen_at DESC LIMIT ?1)
     UNION ALL
     SELECT * FROM (
         SELECT id, peer_id, parent_session_id, name, role, model, brief, worktree_path,
                status, started_at, last_seen_at, ended_at, total_tokens, source_path, 1 AS grp
         FROM subagents WHERE status <> 'running'
         ORDER BY last_seen_at DESC LIMIT ?1))
 ORDER BY grp, last_seen_at DESC
 LIMIT ?1";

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
        LIST_SUBAGENTS_ALL_SQL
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

/// Text that has to be cut has its secrets removed first. Otherwise the cut could split one, and what's left might not
/// be recognised later (item #160). Shorter text is saved whole, and is redacted when it's used.
fn truncate_brief(s: &str, max_bytes: usize, scrub: &dyn Fn(&str) -> String) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let s = scrub(s);
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...\n[truncated]", &s[..end])
}

/// `s` is a whole brief, or one from `truncate_brief`. Secrets are removed before its first line is taken and cut.
fn first_line_title(s: &str, max_chars: usize, scrub: &dyn Fn(&str) -> String) -> String {
    let clean = scrub(s);
    let line = clean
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
/// Predictive pacing above 20% remaining with weight > 0.65 is routine closed-loop control
/// noise — keep it quiet (no warning badge, no operator notice, no push alert).
const PREDICTIVE_LOW_QUOTA_PCT: f64 = 20.0;
const PREDICTIVE_MATERIAL_WEIGHT_MAX: f64 = 0.65;
/// Heavy predictive over-burn (>20% remaining, weight <= 0.65) must persist at least 30 min
/// (and not already be rapidly cooling off) before emitting a throttling notice.
const PREDICTIVE_NOTICE_SUSTAIN_SECS: i64 = 1800; // 30 min
/// Predictive throttling must remain clear at least 30 min before re-arming.
const PREDICTIVE_REARM_CLEAR_SECS: i64 = 1800; // 30 min
/// Minimum cooldown between repeat predictive throttling notices per account.
const PREDICTIVE_NOTICE_COOLDOWN_SECS: i64 = 7200; // 2 hours
/// Upward jump in weekly remaining quota that signals a surprise mid-week reset or quota boost.
const QUOTA_RESET_JUMP_PCT: f64 = 15.0;
/// Smaller upward jump that still signals a reset when quota lands near full (>= 95%).
const QUOTA_RESET_NEAR_FULL_JUMP_PCT: f64 = 5.0;
const QUOTA_RESET_NEAR_FULL_MIN_PCT: f64 = 95.0;
/// Smallest upward jump that signals a scheduled weekly rollover when `weekly_resets_at` advances >= 24h.
const QUOTA_RESET_ROLLOVER_JUMP_PCT: f64 = 2.0;
const QUOTA_RESET_ROLLOVER_ADVANCE_SECS: i64 = 24 * 3600;
/// Reject stale prior-cycle readings whose `weekly_resets_at` jumped backwards by >= 6h.
const QUOTA_RESET_REGRESSION_GUARD_SECS: i64 = 6 * 3600;
/// Minimum cooldown between repeat `quota_reset` notices per account so staged rollouts don't double-alert.
const QUOTA_RESET_COOLDOWN_SECS: i64 = 1800; // 30 min

fn is_low_quota_or_hard_throttle(
    routing_status: &str,
    throttle_mode: &str,
    throttle_override: bool,
    eff_rem: Option<f64>,
    standby_accounts_ready: usize,
) -> bool {
    if throttle_override || !matches!(routing_status, "MODERATE" | "CONSERVE") {
        return false;
    }
    matches!(throttle_mode, "hard_floor" | "undated_fallback")
        || (standby_accounts_ready == 0
            && (routing_status == "CONSERVE"
                || eff_rem.is_some_and(|r| r <= PREDICTIVE_LOW_QUOTA_PCT)))
}

fn is_material_throttle_state(
    routing_status: &str,
    routing_weight: f64,
    throttle_mode: &str,
    throttle_override: bool,
    eff_rem: Option<f64>,
    standby_accounts_ready: usize,
) -> bool {
    if throttle_override || !matches!(routing_status, "MODERATE" | "CONSERVE") {
        return false;
    }
    is_low_quota_or_hard_throttle(
        routing_status,
        throttle_mode,
        throttle_override,
        eff_rem,
        standby_accounts_ready,
    ) || routing_weight <= PREDICTIVE_MATERIAL_WEIGHT_MAX
}

fn throttle_since_key(peer_id: &str, account_id: &str) -> String {
    format!("budget.notice_throttle_since.{peer_id}.{account_id}")
}

fn throttle_clear_key(peer_id: &str, account_id: &str) -> String {
    format!("budget.notice_throttle_clear_since.{peer_id}.{account_id}")
}

fn throttle_last_sent_key(peer_id: &str, account_id: &str) -> String {
    format!("budget.notice_throttle_last_sent.{peer_id}.{account_id}")
}

fn throttle_kind_key(peer_id: &str, account_id: &str) -> String {
    format!("budget.notice_throttle_kind.{peer_id}.{account_id}")
}

fn quota_reset_track_key(peer_id: &str, account_id: &str) -> String {
    format!("budget.notice_reset_track.{peer_id}.{account_id}")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct QuotaResetTrackState {
    weekly_remaining_pct: Option<f64>,
    #[serde(default)]
    rise_base_pct: Option<f64>,
    weekly_resets_at: Option<String>,
    last_notified_at: Option<String>,
}

fn load_quota_reset_track(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Option<QuotaResetTrackState> {
    let raw = get_meta(conn, &quota_reset_track_key(peer_id, account_id))?;
    serde_json::from_str(&raw).ok()
}

fn save_quota_reset_track(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    state: &QuotaResetTrackState,
) -> Result<()> {
    let json = serde_json::to_string(state)?;
    set_meta(conn, &quota_reset_track_key(peer_id, account_id), &json)
}

fn auto_dismiss_throttled_notices_tx(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    now_str: &str,
) -> Result<usize> {
    let n = conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2 AND account = ?3
           AND transition = 'throttled' AND read_at IS NULL",
        params![now_str, peer_id, account_id],
    )?;
    Ok(n)
}

fn refresh_unread_throttled_notice_tx(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    title: &str,
    body: &str,
    details: &serde_json::Value,
    now_str: &str,
) -> Result<bool> {
    let latest_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM operator_notices
             WHERE kind = 'budget_notice' AND peer_id = ?1 AND account = ?2
               AND transition = 'throttled' AND read_at IS NULL
             ORDER BY id DESC LIMIT 1",
            params![peer_id, account_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = latest_id else {
        return Ok(false);
    };
    conn.execute(
        "UPDATE operator_notices SET title = ?1, body = ?2, details_json = ?3 WHERE id = ?4",
        params![title, body, details.to_string(), id],
    )?;
    // Supersede any older duplicate unread throttling rows for this account so stacks never form.
    conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2 AND account = ?3
           AND transition = 'throttled' AND read_at IS NULL AND id < ?4",
        params![now_str, peer_id, account_id, id],
    )?;
    Ok(true)
}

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

pub(crate) fn title_case_peer(peer_id: &str) -> String {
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

pub(crate) fn notify_budget_notice_async(ws: &Workspace, conn: &Connection, rec: &OperatorNoticeRecord) {
    let has_subs: bool = conn
        .query_row("SELECT COUNT(*) FROM push_subscriptions", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        > 0;
    if has_subs {
        let tag = if matches!(rec.transition.as_str(), "quota_reset" | "standby_login_required") {
            format!("peerswarm-budget-{}-{}-{}", rec.peer_id, rec.account, rec.transition)
        } else {
            format!("peerswarm-budget-{}-{}", rec.peer_id, rec.transition)
        };
        crate::push::notify_async(
            ws,
            rec.title.clone(),
            rec.body.clone(),
            rec.url.clone(),
            tag,
            None,
        );
    }
}

fn standby_login_notice_meta_key(peer_id: &str, account_id: &str) -> String {
    format!("usage.standby_login_notice.{peer_id}.{account_id}")
}

fn clear_standby_login_required_notice_tx(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    now_str: &str,
) -> Result<usize> {
    let n = conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2 AND account = ?3
           AND transition = 'standby_login_required' AND read_at IS NULL",
        params![now_str, peer_id, account_id],
    )?;
    let _ = delete_meta(conn, &standby_login_notice_meta_key(peer_id, account_id));
    Ok(n)
}

fn clear_standby_login_required_notice(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
) -> Result<usize> {
    clear_standby_login_required_notice_tx(conn, peer_id, account_id, &now_iso())
}

fn refresh_unread_standby_login_notice_tx(
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    title: &str,
    body: &str,
    details: &serde_json::Value,
    now_str: &str,
) -> Result<bool> {
    let latest_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM operator_notices
             WHERE kind = 'budget_notice' AND peer_id = ?1 AND account = ?2
               AND transition = 'standby_login_required' AND read_at IS NULL
             ORDER BY id DESC LIMIT 1",
            params![peer_id, account_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = latest_id else {
        return Ok(false);
    };
    conn.execute(
        "UPDATE operator_notices SET title = ?1, body = ?2, details_json = ?3 WHERE id = ?4",
        params![title, body, details.to_string(), id],
    )?;
    conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2 AND account = ?3
           AND transition = 'standby_login_required' AND read_at IS NULL AND id < ?4",
        params![now_str, peer_id, account_id, id],
    )?;
    Ok(true)
}

/// Emit one deduplicated `standby_login_required` operator notice + Web Push when a standby
/// account probe hits a CLI login screen. Refreshes any still-unread notice in place and
/// auto-dismisses once a subsequent probe succeeds for that account.
pub(crate) fn emit_standby_login_required_notice(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    account_id: &str,
    reason: &str,
) -> Result<Option<OperatorNoticeRecord>> {
    let now_str = now_iso();
    let peer_cfg = ws.config.peers.get(peer_id);
    let vendor = peer_cfg.map(|p| p.vendor.as_str()).unwrap_or("");
    let cli = peer_cfg.map(|p| p.cli.as_str()).unwrap_or(peer_id);
    let peer_title = title_case_peer(peer_id);
    let title = format!("{peer_title} standby '{account_id}' requires login");
    let body = format!(
        "Standby account '{account_id}' for {peer_title} cannot refresh usage because its {cli} credentials expired or require login ({reason}). Re-authenticate the '{account_id}' profile so standby refresh and failover stay ready."
    );
    let details = serde_json::json!({
        "peer_id": peer_id,
        "account_id": account_id,
        "cli": cli,
        "reason": reason,
        "detected_at": now_str,
    });
    let meta_key = standby_login_notice_meta_key(peer_id, account_id);
    if get_meta(conn, &meta_key).is_some() {
        let _ = refresh_unread_standby_login_notice_tx(
            conn,
            peer_id,
            account_id,
            &title,
            &body,
            &details,
            &now_str,
        );
        return Ok(None);
    }

    conn.execute_batch("SAVEPOINT standby_login_notice")?;
    let res = (|| -> Result<OperatorNoticeRecord> {
        let _ = clear_standby_login_required_notice_tx(conn, peer_id, account_id, &now_str)?;
        let rec = insert_budget_notice_tx(
            conn,
            "warn",
            peer_id,
            vendor,
            account_id,
            "standby_login_required",
            "ready",
            "login_required",
            &title,
            &body,
            details,
        )?;
        let _ = set_meta(conn, &meta_key, &now_str);
        Ok(rec)
    })();
    match res {
        Ok(rec) => {
            conn.execute_batch("RELEASE SAVEPOINT standby_login_notice")?;
            notify_budget_notice_async(ws, conn, &rec);
            Ok(Some(rec))
        }
        Err(e) => {
            let _ = conn.execute_batch(
                "ROLLBACK TO SAVEPOINT standby_login_notice; RELEASE SAVEPOINT standby_login_notice;",
            );
            Err(e)
        }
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

    // Acquire the write lock before reading the state: upgrading a deferred
    // read transaction can fail immediately with SQLITE_BUSY_SNAPSHOT.
    // Commit state and notice together, then dispatch Web Push (Review #43 N2).
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let rec = {
        let mut peer_st = load_budget_notice_state(&tx, &sw.peer_id, "__peer__")?.unwrap_or(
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
        save_budget_notice_state(&tx, &sw.peer_id, "__peer__", &peer_st)?;

        insert_budget_notice_tx(
            &tx,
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
        )?
    };
    tx.commit()?;
    notify_budget_notice_async(ws, conn, &rec);
    Ok(Some(rec))
}

/// Evaluate all budget/account state transitions with hysteresis and emit de-duplicated
/// `operator_notices` (never firing on the first-ever baseline observation, §9.2).
pub fn evaluate_budget_notices(
    ws: &Workspace,
    conn: &Connection,
) -> Result<Vec<OperatorNoticeRecord>> {
    evaluate_budget_notices_at(ws, conn, Utc::now())
}

pub fn evaluate_budget_notices_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Vec<OperatorNoticeRecord>> {
    let report = compute_budget_report(ws, conn)?;
    let now_str = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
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
            let throttle_mode = peer
                .pacing
                .as_ref()
                .map(|p| p.throttle_mode.as_str())
                .unwrap_or("");
            let is_low_quota_throttled = acc.is_active
                && is_low_quota_or_hard_throttle(
                    &peer.routing_status,
                    throttle_mode,
                    peer.throttle_override,
                    eff_rem,
                    peer.standby_accounts_ready,
                );
            let is_throttled_now = acc.is_active
                && is_material_throttle_state(
                    &peer.routing_status,
                    peer.routing_weight,
                    throttle_mode,
                    peer.throttle_override,
                    eff_rem,
                    peer.standby_accounts_ready,
                );
            let is_heavy_predictive = is_throttled_now && !is_low_quota_throttled;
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
                let _ = save_quota_reset_track(
                    conn,
                    &peer.peer_id,
                    &acc.account_id,
                    &QuotaResetTrackState {
                        weekly_remaining_pct: acc.weekly_remaining_pct,
                        rise_base_pct: acc.weekly_remaining_pct,
                        weekly_resets_at: acc.weekly_resets_at.clone(),
                        last_notified_at: None,
                    },
                );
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

                // 2. `throttled` transition + narrow-band noise filter + sustain/cooldown + auto-dismiss/replace
                let since_key = throttle_since_key(&peer.peer_id, &acc.account_id);
                let clear_key = throttle_clear_key(&peer.peer_id, &acc.account_id);
                let sent_key = throttle_last_sent_key(&peer.peer_id, &acc.account_id);
                let kind_key = throttle_kind_key(&peer.peer_id, &acc.account_id);
                let build_throttle_copy = || {
                    let title = format!(
                        "{peer_title} entered {} throttling",
                        peer.routing_status
                    );
                    let standby_clause = if peer.standby_accounts_ready == 0 {
                        "with no standby account available".to_string()
                    } else {
                        let standby_list: Vec<String> = peer
                            .accounts
                            .iter()
                            .filter(|a| !a.is_active)
                            .filter_map(|a| {
                                let rem = match (a.weekly_remaining_pct, a.five_hour_remaining_pct) {
                                    (Some(w), Some(h)) => Some(w.min(h)),
                                    (Some(w), None) => Some(w),
                                    (None, Some(h)) => Some(h),
                                    (None, None) => None,
                                };
                                (!a.exhausted
                                    && rem.is_none_or(|v| v > ws.config.budget.failover_below_pct))
                                    .then(|| format!("'{}' at {}", a.account_id, fmt_opt_pct(rem)))
                            })
                            .collect();
                        let pool_str = peer
                            .aggregate_remaining_pct
                            .map(|p| format!("; pool {:.1}% remaining", p))
                            .unwrap_or_default();
                        if standby_list.is_empty() {
                            format!(
                                "with {} standby account(s) ready{pool_str}",
                                peer.standby_accounts_ready
                            )
                        } else {
                            format!("with standby {} ready{pool_str}", standby_list.join(", "))
                        }
                    };
                    let body = format!(
                        "Account '{}' is at {} remaining {standby_clause} ({}).",
                        acc.account_id,
                        fmt_opt_pct(eff_rem),
                        peer.routing_reason
                    );
                    let details = serde_json::json!({
                        "routing_status": peer.routing_status,
                        "routing_weight": peer.routing_weight,
                        "effective_remaining_pct": eff_rem,
                        "weekly_remaining_pct": acc.weekly_remaining_pct,
                        "five_hour_remaining_pct": acc.five_hour_remaining_pct,
                        "standby_accounts_ready": peer.standby_accounts_ready,
                        "aggregate_remaining_pct": peer.aggregate_remaining_pct,
                    });
                    (title, body, details)
                };

                if !st.throttled_active {
                    if is_low_quota_throttled {
                        let _ = delete_meta(conn, &since_key);
                        let _ = delete_meta(conn, &clear_key);
                        let _ = set_meta(conn, &kind_key, "low_quota");
                        // Replace any lingering unread throttling notice so stacks never form.
                        let _ = auto_dismiss_throttled_notices_tx(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &now_str,
                        )?;
                        st.throttled_active = true;
                        let (title, body, details) = build_throttle_copy();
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
                    } else if is_heavy_predictive {
                        let _ = delete_meta(conn, &clear_key);
                        let in_cooldown = meta_time_within_at(
                            conn,
                            &sent_key,
                            PREDICTIVE_NOTICE_COOLDOWN_SECS,
                            now,
                        );
                        if !in_cooldown {
                            let prev_since = get_meta(conn, &since_key)
                                .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok());
                            let should_fire = match prev_since {
                                None => {
                                    let seed = serde_json::json!({
                                        "since": now_str,
                                        "weight": peer.routing_weight,
                                        "rem": eff_rem,
                                    });
                                    let _ = set_meta(conn, &since_key, &seed.to_string());
                                    false
                                }
                                Some(v) => {
                                    let started = v
                                        .get("since")
                                        .and_then(|s| s.as_str())
                                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                                        .map(|dt| dt.with_timezone(&Utc));
                                    let start_w = v
                                        .get("weight")
                                        .and_then(|x| x.as_f64())
                                        .unwrap_or(peer.routing_weight);
                                    let start_rem = v.get("rem").and_then(|x| x.as_f64());
                                    let sustained = started
                                        .is_some_and(|dt| (now - dt).num_seconds() >= PREDICTIVE_NOTICE_SUSTAIN_SECS);
                                    let not_improving = peer.routing_weight <= start_w + 0.05
                                        || eff_rem.zip(start_rem).is_some_and(|(cur, prev)| cur < prev);
                                    sustained && not_improving
                                }
                            };
                            if should_fire {
                                let _ = delete_meta(conn, &since_key);
                                let _ = set_meta(conn, &sent_key, &now_str);
                                let _ = set_meta(conn, &kind_key, "predictive");
                                let _ = auto_dismiss_throttled_notices_tx(
                                    conn,
                                    &peer.peer_id,
                                    &acc.account_id,
                                    &now_str,
                                )?;
                                st.throttled_active = true;
                                let (title, body, details) = build_throttle_copy();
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
                        }
                    } else {
                        // Not materially throttled -> reset sustain timer and auto-dismiss stale notices.
                        let _ = delete_meta(conn, &since_key);
                        let _ = auto_dismiss_throttled_notices_tx(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &now_str,
                        )?;
                    }
                } else if is_throttled_now {
                    // Already active and still materially throttled: refresh the single unread
                    // notice in-place with latest numbers (no new row, no duplicate push).
                    let _ = delete_meta(conn, &clear_key);
                    if is_low_quota_throttled {
                        let _ = set_meta(conn, &kind_key, "low_quota");
                    }
                    let (title, body, details) = build_throttle_copy();
                    let _ = refresh_unread_throttled_notice_tx(
                        conn,
                        &peer.peer_id,
                        &acc.account_id,
                        &title,
                        &body,
                        &details,
                        &now_str,
                    )?;
                } else {
                    // Exited material throttling: auto-dismiss once recovered / overridden / superseded.
                    let _ = delete_meta(conn, &since_key);
                    let was_predictive = get_meta(conn, &kind_key).as_deref() == Some("predictive");
                    if peer.throttle_override {
                        st.throttled_active = false;
                        let _ = delete_meta(conn, &clear_key);
                        let _ = delete_meta(conn, &kind_key);
                        let _ = auto_dismiss_throttled_notices_tx(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &now_str,
                        )?;
                    } else if peer.routing_status == "EXHAUSTED" {
                        // Exhausted supersedes any unread throttling banner, while keeping
                        // `throttled_active = true` latched so 0% <-> 3%..10% flickers do not
                        // re-fire `throttled` until quota truly recovers above 25%.
                        let _ = delete_meta(conn, &clear_key);
                        let _ = set_meta(conn, &kind_key, "low_quota");
                        let _ = auto_dismiss_throttled_notices_tx(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &now_str,
                        )?;
                    } else if was_predictive {
                        // Immediately auto-dismiss the unread predictive notice once pressure clears,
                        // and require 30m clear before re-arming so boundary wiggles cannot re-fire.
                        let _ = auto_dismiss_throttled_notices_tx(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &now_str,
                        )?;
                        let clear_since = get_meta(conn, &clear_key)
                            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
                            .map(|dt| dt.with_timezone(&Utc));
                        match clear_since {
                            None => {
                                let _ = set_meta(conn, &clear_key, &now_str);
                            }
                            Some(dt) if (now - dt).num_seconds() >= PREDICTIVE_REARM_CLEAR_SECS => {
                                st.throttled_active = false;
                                let _ = delete_meta(conn, &clear_key);
                                let _ = delete_meta(conn, &kind_key);
                            }
                            _ => {}
                        }
                    } else {
                        // Low-quota hysteresis: stay latched inside 20..25% bounce band, re-arm + auto-dismiss > 25%, FULL, or when standby becomes ready.
                        let recovered = eff_rem.map(|r| r > THROTTLED_REARM_PCT).unwrap_or(false)
                            || acc
                                .weekly_remaining_pct
                                .map(|r| r > THROTTLED_REARM_PCT)
                                .unwrap_or(false)
                            || peer.routing_status == "FULL"
                            || peer.standby_accounts_ready > 0;
                        if recovered {
                            st.throttled_active = false;
                            let _ = delete_meta(conn, &clear_key);
                            let _ = delete_meta(conn, &kind_key);
                            let _ = auto_dismiss_throttled_notices_tx(
                                conn,
                                &peer.peer_id,
                                &acc.account_id,
                                &now_str,
                            )?;
                        }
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

                // 4. `quota_reset` upward-jump / weekly reset detection (active AND standby accounts)
                match load_quota_reset_track(conn, &peer.peer_id, &acc.account_id) {
                    None => {
                        // First observation after upgrade for an existing account: seed silently (0 notices).
                        save_quota_reset_track(
                            conn,
                            &peer.peer_id,
                            &acc.account_id,
                            &QuotaResetTrackState {
                                weekly_remaining_pct: acc.weekly_remaining_pct,
                                rise_base_pct: acc.weekly_remaining_pct,
                                weekly_resets_at: acc.weekly_resets_at.clone(),
                                last_notified_at: None,
                            },
                        )?;
                    }
                    Some(mut track) => {
                        if let Some(cur_weekly) = acc.weekly_remaining_pct.filter(|v| v.is_finite()) {
                            let prev_reset_dt = track
                                .weekly_resets_at
                                .as_deref()
                                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                                .map(|dt| dt.with_timezone(&Utc));
                            let cur_reset_dt = acc
                                .weekly_resets_at
                                .as_deref()
                                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                                .map(|dt| dt.with_timezone(&Utc));
                            let reset_delta_secs = prev_reset_dt
                                .zip(cur_reset_dt)
                                .map(|(prev_dt, cur_dt)| (cur_dt - prev_dt).num_seconds());
                            let reset_advanced = reset_delta_secs
                                .is_some_and(|secs| secs >= QUOTA_RESET_ROLLOVER_ADVANCE_SECS);
                            let reset_regressed = reset_delta_secs
                                .is_some_and(|secs| secs <= -QUOTA_RESET_REGRESSION_GUARD_SECS);

                            if !reset_regressed {
                                let last_weekly = track.weekly_remaining_pct.filter(|v| v.is_finite());
                                let mut fired_or_suppressed = false;
                                if let Some(prev_last) = last_weekly {
                                    let rise_base = if cur_weekly < prev_last {
                                        cur_weekly
                                    } else {
                                        track
                                            .rise_base_pct
                                            .filter(|v| v.is_finite())
                                            .unwrap_or(prev_last)
                                            .min(prev_last)
                                    };
                                    let delta = cur_weekly - rise_base;
                                    let is_reset = delta >= QUOTA_RESET_JUMP_PCT
                                        || (delta >= QUOTA_RESET_NEAR_FULL_JUMP_PCT
                                            && cur_weekly >= QUOTA_RESET_NEAR_FULL_MIN_PCT)
                                        || (delta >= QUOTA_RESET_ROLLOVER_JUMP_PCT && reset_advanced);
                                    if is_reset {
                                        fired_or_suppressed = true;
                                        let in_cooldown = track
                                            .last_notified_at
                                            .as_deref()
                                            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                                            .is_some_and(|dt| {
                                                (0..QUOTA_RESET_COOLDOWN_SECS)
                                                    .contains(&(now - dt.with_timezone(&Utc)).num_seconds())
                                            });
                                        if !in_cooldown {
                                            let target_label = if peer.accounts.len() > 1 {
                                                format!("{peer_title} ({})", acc.account_id)
                                            } else {
                                                peer_title.clone()
                                            };
                                            let title = format!("Reset Detected for {target_label}");
                                            let reset_suffix = match (cur_reset_dt, acc.weekly_resets_at.as_deref()) {
                                                (Some(dt), _) if dt > now => {
                                                    let mins = (dt - now).num_minutes().max(1);
                                                    let days = mins / (24 * 60);
                                                    let hours = (mins % (24 * 60)) / 60;
                                                    let rem_mins = mins % 60;
                                                    if days > 0 {
                                                        format!("; next reset in {days}d {hours}h")
                                                    } else if hours > 0 {
                                                        format!("; next reset in {hours}h {rem_mins}m")
                                                    } else {
                                                        format!("; next reset in {rem_mins}m")
                                                    }
                                                }
                                                (_, Some(raw)) if !raw.is_empty() => format!("; next reset {raw}"),
                                                _ => String::new(),
                                            };
                                            let body = format!(
                                                "Weekly quota for {target_label} jumped from {rise_base:.1}% to {cur_weekly:.1}% (+{delta:.1}%){reset_suffix}."
                                            );
                                            let details = serde_json::json!({
                                                "prev_weekly_remaining_pct": rise_base,
                                                "weekly_remaining_pct": cur_weekly,
                                                "delta_pct": (delta * 10.0).round() / 10.0,
                                                "prev_weekly_resets_at": track.weekly_resets_at,
                                                "weekly_resets_at": acc.weekly_resets_at,
                                                "reset_advanced": reset_advanced,
                                                "is_active": acc.is_active,
                                                "source": acc.source,
                                            });
                                            let rec = insert_budget_notice_tx(
                                                conn,
                                                "info",
                                                &peer.peer_id,
                                                &peer.vendor,
                                                &acc.account_id,
                                                "quota_reset",
                                                &format!("{rise_base:.1}%"),
                                                &format!("{cur_weekly:.1}%"),
                                                &title,
                                                &body,
                                                details,
                                            )?;
                                            acct_emitted.push(rec);
                                            track.last_notified_at = Some(now_str.clone());
                                        }
                                    }
                                    track.rise_base_pct = if fired_or_suppressed || cur_weekly < prev_last {
                                        Some(cur_weekly)
                                    } else {
                                        Some(rise_base)
                                    };
                                } else {
                                    track.rise_base_pct = Some(cur_weekly);
                                }
                                track.weekly_remaining_pct = Some(cur_weekly);
                                if acc.weekly_resets_at.is_some() {
                                    track.weekly_resets_at = acc.weekly_resets_at.clone();
                                }
                                save_quota_reset_track(conn, &peer.peer_id, &acc.account_id, &track)?;
                            }
                        }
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

#[derive(Debug, Clone, PartialEq)]
pub struct ActiveSessionMetrics {
    pub peer_id: String,
    pub session_key: String,
    pub path: PathBuf,
    pub size_bytes: u64,
    pub started_at: Option<DateTime<Utc>>,
    pub age_secs: Option<i64>,
}

fn parse_codex_rollout_filename_ts(path: &Path) -> Option<DateTime<Utc>> {
    // Filename format: `rollout-2026-11-29T14-21-34-<uuid>.jsonl` (local wall time)
    let stem = path.file_stem()?.to_str()?;
    let rest = stem.strip_prefix("rollout-")?;
    if rest.len() < 19 {
        return None;
    }
    let stamp = &rest[..19];
    let naive = chrono::NaiveDateTime::parse_from_str(stamp, "%Y-%m-%dT%H-%M-%S").ok()?;
    chrono::Local
        .from_local_datetime(&naive)
        .earliest()
        .map(|dt| dt.with_timezone(&Utc))
        .or_else(|| Some(DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc)))
}

fn extract_jsonl_started_at(path: &Path) -> Option<DateTime<Utc>> {
    let f = File::open(path).ok()?;
    let mut reader = BufReader::new(f);
    let mut bytes_read = 0usize;
    let mut earliest: Option<DateTime<Utc>> = None;
    for _ in 0..16 {
        let mut line = String::new();
        let n = reader.read_line(&mut line).ok()?;
        if n == 0 {
            break;
        }
        bytes_read += n;
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) {
            let candidates = [
                v.get("timestamp").and_then(|x| x.as_str()),
                v.get("created_at").and_then(|x| x.as_str()),
                v.get("ts").and_then(|x| x.as_str()),
                v.get("payload")
                    .and_then(|p| p.get("timestamp"))
                    .and_then(|x| x.as_str()),
            ];
            for raw in candidates.into_iter().flatten() {
                if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
                    let utc = dt.with_timezone(&Utc);
                    earliest = Some(match earliest {
                        Some(prev) => prev.min(utc),
                        None => utc,
                    });
                }
            }
        }
        if earliest.is_some() || bytes_read >= 64 * 1024 {
            break;
        }
    }
    if earliest.is_some() {
        return earliest;
    }
    if let Some(ts) = parse_codex_rollout_filename_ts(path) {
        return Some(ts);
    }
    std::fs::metadata(path)
        .ok()
        .and_then(|m| m.created().ok())
        .map(DateTime::<Utc>::from)
}

fn pick_newest_mtime_path(paths: Vec<PathBuf>) -> Option<PathBuf> {
    paths.into_iter().max_by_key(|p| {
        std::fs::metadata(p)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::UNIX_EPOCH)
    })
}

/// Inspect the active root coordinator session file (never child subagent files) for `peer_id`.
pub(crate) fn inspect_active_coordinator_session_in(
    home: &Path,
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> Option<ActiveSessionMetrics> {
    let peer_cfg = ws.config.peers.get(peer_id)?;
    let (session_id, active_acc_id): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT session_id, active_account_id FROM peers WHERE id = ?1",
            params![peer_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .ok()
        .flatten()
        .unwrap_or((None, None));
    let session_id = session_id.filter(|s| !s.trim().is_empty());
    let repo_str = ws.repo_root.display().to_string();

    let chosen: Option<PathBuf> = match peer_cfg.cli.as_str() {
        "claude" => {
            let roots: Vec<PathBuf> =
                discover_claude_coordinator_jsonl_files(home, ws, peer_id, session_id.as_deref())
                    .into_iter()
                    .filter(|(_, is_sub)| !*is_sub)
                    .map(|(p, _)| p)
                    .collect();
            session_id
                .as_deref()
                .and_then(|sid| {
                    roots
                        .iter()
                        .find(|p| p.file_stem().and_then(|s| s.to_str()) == Some(sid))
                        .cloned()
                })
                .or_else(|| pick_newest_mtime_path(roots))
        }
        "codex" => {
            let main_wt = ws.peer_main_worktree(peer_id);
            let scope = if main_wt.exists() {
                main_wt.display().to_string()
            } else {
                repo_str.clone()
            };
            let roots: Vec<PathBuf> = discover_codex_jsonl_files(home, &scope, session_id.as_deref())
                .into_iter()
                .filter(|p| !codex_rollout_is_child(p))
                .filter(|p| {
                    session_id
                        .as_deref()
                        .is_some_and(|sid| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.contains(sid)))
                        || codex_file_matches_repo(p, &scope)
                })
                .collect();
            pick_newest_mtime_path(roots)
        }
        "agy" => {
            let acc_cfg = active_acc_id
                .as_deref()
                .and_then(|id| peer_cfg.find_account(id));
            let profile_dir = agy_profile_dir_for_account(home, acc_cfg.as_ref());
            let roots: Vec<PathBuf> = discover_agy_coordinator_jsonl_files_in(
                &profile_dir,
                ws,
                peer_id,
                &repo_str,
                session_id.as_deref(),
            )
            .into_iter()
            .filter(|(_, is_sub)| !*is_sub)
            .map(|(p, _)| p)
            .collect();
            session_id
                .as_deref()
                .and_then(|sid| {
                    roots
                        .iter()
                        .find(|p| p.to_string_lossy().contains(sid))
                        .cloned()
                })
                .or_else(|| pick_newest_mtime_path(roots))
        }
        "grok" => {
            let acc_cfg = active_acc_id
                .as_deref()
                .and_then(|id| peer_cfg.find_account(id));
            let grok_home = grok_profile_dir_for_account(home, peer_cfg, acc_cfg.as_ref());
            let sessions = discover_grok_coordinator_sessions_in(
                &grok_home,
                ws,
                peer_id,
                session_id.as_deref(),
            );
            let chosen_dir = session_id
                .as_deref()
                .and_then(|sid| sessions.iter().find(|(id, _, _)| id == sid))
                .or_else(|| sessions.iter().find(|(_, _, is_sub)| !*is_sub))
                .or_else(|| sessions.first())
                .map(|(_, dir, _)| dir.clone());
            if let Some(dir) = chosen_dir {
                let db_path = dir.join("session.sqlite");
                if db_path.is_file() {
                    let db_len = std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
                    let wal_len = std::fs::metadata(dir.join("session.sqlite-wal"))
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let size_bytes = db_len.saturating_add(wal_len);
                    let started_at = std::fs::read_to_string(dir.join("meta.json"))
                        .ok()
                        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                        .and_then(|v| v.get("createdAtMs").and_then(|x| x.as_i64()))
                        .and_then(DateTime::<Utc>::from_timestamp_millis);
                    let age_secs = started_at.map(|s| (now - s).num_seconds().max(0));
                    let session_key = std::fs::canonicalize(&db_path)
                        .unwrap_or_else(|_| db_path.clone())
                        .to_string_lossy()
                        .into_owned();
                    return Some(ActiveSessionMetrics {
                        peer_id: peer_id.to_string(),
                        session_key,
                        path: db_path,
                        size_bytes,
                        started_at,
                        age_secs,
                    });
                }
            }
            None
        }
        _ => None,
    };

    let path = chosen?;
    let meta = std::fs::metadata(&path).ok()?;
    let size_bytes = meta.len();
    let started_at = extract_jsonl_started_at(&path);
    let age_secs = started_at.map(|s| (now - s).num_seconds().max(0));
    let session_key = std::fs::canonicalize(&path)
        .unwrap_or_else(|_| path.clone())
        .to_string_lossy()
        .into_owned();
    Some(ActiveSessionMetrics {
        peer_id: peer_id.to_string(),
        session_key,
        path,
        size_bytes,
        started_at,
        age_secs,
    })
}

fn session_rotation_meta_key(peer_id: &str) -> String {
    format!("session.rotation_notice.{peer_id}")
}

/// Not while a rotation started from the notice is under way, nor after it failed: the operator dismisses that one.
fn auto_dismiss_session_rotation_notices_tx(
    conn: &Connection,
    peer_id: &str,
    now_str: &str,
) -> Result<usize> {
    let n = conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2
           AND transition = 'session_rotation_due' AND read_at IS NULL
           AND COALESCE(json_extract(details_json, '$.rotation.state'), '') NOT IN ('waiting', 'rotating', 'failed')",
        params![now_str, peer_id],
    )?;
    Ok(n)
}

fn refresh_unread_session_rotation_notice_tx(
    conn: &Connection,
    peer_id: &str,
    title: &str,
    body: &str,
    details: &serde_json::Value,
    now_str: &str,
) -> Result<bool> {
    let latest_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM operator_notices
             WHERE kind = 'budget_notice' AND peer_id = ?1
               AND transition = 'session_rotation_due' AND read_at IS NULL
               AND json_extract(details_json, '$.session_key') = ?2
             ORDER BY id DESC LIMIT 1",
            params![peer_id, details["session_key"].as_str()],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = latest_id else {
        return Ok(false);
    };
    // A rotation asked for on this notice (#734) is kept. One statement, so its thread can't save in between.
    conn.execute(
        "UPDATE operator_notices SET title = ?1, body = ?2,
                details_json = CASE WHEN json_extract(details_json, '$.rotation') IS NULL THEN ?3
                    ELSE json_set(?3, '$.rotation', json(json_extract(details_json, '$.rotation'))) END
         WHERE id = ?4",
        params![title, body, details.to_string(), id],
    )?;
    conn.execute(
        "UPDATE operator_notices SET read_at = ?1
         WHERE kind = 'budget_notice' AND peer_id = ?2
           AND transition = 'session_rotation_due' AND read_at IS NULL AND id < ?3
           AND COALESCE(json_extract(details_json, '$.rotation.state'), '') NOT IN ('waiting', 'rotating', 'failed')",
        params![now_str, peer_id, id],
    )?;
    Ok(true)
}

/// Evaluate active coordinator session file sizes and ages across all configured peers.
/// Emits one deduplicated `session_rotation_due` notice + Web Push per oversized/aged session,
/// refreshes any still-unread notice in place, and auto-dismisses once rotated to a fresh session.
pub fn evaluate_session_rotation_notices(
    ws: &Workspace,
    conn: &Connection,
) -> Result<Vec<OperatorNoticeRecord>> {
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    evaluate_session_rotation_notices_in_home(&home, ws, conn, Utc::now())
}

pub(crate) fn evaluate_session_rotation_notices_in_home(
    home: &Path,
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Vec<OperatorNoticeRecord>> {
    let warn_mb = ws.config.watchdog.session_rotate_warn_mb;
    let warn_days = ws.config.watchdog.session_rotate_warn_days;
    let now_str = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut emitted = Vec::new();
    let mut peer_ids: Vec<&String> = ws.config.peers.keys().collect();
    peer_ids.sort();

    for peer_id in peer_ids {
        let meta_key = session_rotation_meta_key(peer_id);
        if warn_mb == 0 && warn_days == 0 {
            let _ = auto_dismiss_session_rotation_notices_tx(conn, peer_id, &now_str);
            let _ = delete_meta(conn, &meta_key);
            continue;
        }
        let Some(metrics) = inspect_active_coordinator_session_in(home, ws, conn, peer_id, now) else {
            continue;
        };
        let warn_bytes = warn_mb.saturating_mul(1024 * 1024);
        let warn_age_secs = (warn_days as i64).saturating_mul(86_400);
        let over_size = warn_mb > 0 && metrics.size_bytes >= warn_bytes;
        let over_age = warn_days > 0 && metrics.age_secs.is_some_and(|s| s >= warn_age_secs);

        if !(over_size || over_age) {
            let _ = auto_dismiss_session_rotation_notices_tx(conn, peer_id, &now_str);
            let _ = delete_meta(conn, &meta_key);
            continue;
        }

        let size_mb = metrics.size_bytes as f64 / (1024.0 * 1024.0);
        let age_days = metrics.age_secs.map(|s| s as f64 / 86_400.0);
        let mut triggers = Vec::new();
        if over_size {
            triggers.push(format!("{size_mb:.0} MB >= {warn_mb} MB"));
        }
        if over_age {
            if let Some(d) = age_days {
                triggers.push(format!("{d:.1}d >= {warn_days}d"));
            }
        }
        let age_clause = age_days
            .map(|d| format!(" and {d:.1}d old"))
            .unwrap_or_default();
        let peer_title = title_case_peer(peer_id);
        let cmd = format!(
            "peerswarm restart --peer {peer_id} --fresh --reason \"session rotation\""
        );
        let title = format!("{peer_title} session due for rotation");
        let body = format!(
            "Active {peer_id} session is {size_mb:.0} MB{age_clause} ({}). Rotate with handoff: `{cmd}`",
            triggers.join(", ")
        );
        let details = serde_json::json!({
            "size_bytes": metrics.size_bytes,
            "size_mb": (size_mb * 10.0).round() / 10.0,
            "age_days": age_days.map(|d| (d * 10.0).round() / 10.0),
            "warn_mb": warn_mb,
            "warn_days": warn_days,
            "session_key": metrics.session_key,
            "command": cmd,
        });

        let prev_key = get_meta(conn, &meta_key)
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|v| v.get("session_key").and_then(|s| s.as_str()).map(String::from));

        if prev_key.as_deref() == Some(metrics.session_key.as_str()) {
            let _ = refresh_unread_session_rotation_notice_tx(
                conn,
                peer_id,
                &title,
                &body,
                &details,
                &now_str,
            );
            continue;
        }

        let peer_cfg = &ws.config.peers[peer_id];
        let account_id = crate::accounts::active_account_id(conn, peer_id)
            .unwrap_or_else(|_| "default".to_string());
        conn.execute_batch("SAVEPOINT session_rotation_notice")?;
        let res = (|| -> Result<OperatorNoticeRecord> {
            let _ = auto_dismiss_session_rotation_notices_tx(conn, peer_id, &now_str)?;
            let mut rec = insert_budget_notice_tx(
                conn,
                "warn",
                peer_id,
                &peer_cfg.vendor,
                &account_id,
                "session_rotation_due",
                "active",
                "rotation_due",
                &title,
                &body,
                details,
            )?;
            // It opens the confirm step for this notice (#734). It never rotates by itself.
            rec.url = format!("/?inbox=1#rotate/{}", rec.id);
            conn.execute("UPDATE operator_notices SET url = ?1 WHERE id = ?2", params![rec.url, rec.id])?;
            let state = serde_json::json!({
                "session_key": metrics.session_key,
                "notified_at": now_str,
                "size_bytes": metrics.size_bytes,
            });
            let _ = set_meta(conn, &meta_key, &state.to_string());
            Ok(rec)
        })();
        match res {
            Ok(rec) => {
                conn.execute_batch("RELEASE SAVEPOINT session_rotation_notice")?;
                notify_budget_notice_async(ws, conn, &rec);
                emitted.push(rec);
            }
            Err(e) => {
                let _ = conn.execute_batch(
                    "ROLLBACK TO SAVEPOINT session_rotation_notice; RELEASE SAVEPOINT session_rotation_notice;",
                );
                return Err(e);
            }
        }
    }

    Ok(emitted)
}

const OPERATOR_NOTICE_COLUMNS: &str = "id, kind, severity, peer_id, vendor, account, transition,
    old_state, new_state, title, body, url, details_json, created_at, read_at";

fn operator_notice_from_row(r: &rusqlite::Row) -> rusqlite::Result<OperatorNoticeRecord> {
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
}

pub(crate) fn operator_notice(conn: &Connection, id: i64) -> Result<Option<OperatorNoticeRecord>> {
    Ok(conn
        .query_row(
            &format!("SELECT {OPERATOR_NOTICE_COLUMNS} FROM operator_notices WHERE id = ?1"),
            params![id],
            operator_notice_from_row,
        )
        .optional()?)
}

/// The newest `limit` notices, and any older one whose session rotation (#734) is waiting or running, or failed and
/// is still unread.
pub fn list_operator_notices(conn: &Connection, limit: i64) -> Result<Vec<OperatorNoticeRecord>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {OPERATOR_NOTICE_COLUMNS}
         FROM operator_notices
         WHERE id IN (SELECT id FROM operator_notices ORDER BY id DESC LIMIT ?1)
            OR (transition = 'session_rotation_due'
                AND (json_extract(details_json, '$.rotation.state') IN ('waiting', 'rotating')
                     OR (json_extract(details_json, '$.rotation.state') = 'failed' AND read_at IS NULL)))
         ORDER BY id DESC"
    ))?;
    let rows = stmt.query_map(params![limit.max(1)], operator_notice_from_row)?;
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
mod token_rollup_tests {
    //! #531: the hourly rollup must give exactly the raw `token_deltas` sums, at every window edge, after inserts,
    //! deletes, updates and the default-account migration.
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    const PEERS: [&str; 2] = ["claude", "codex"];
    const ACCOUNTS: [&str; 2] = ["a1", "a2"];
    const MODELS: [&str; 3] = ["", "opus", "gpt-6.2-sol"];

    fn base() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap()
    }

    /// A `created_at` in one of the shapes the table holds or could hold, with extra weight on hour edges.
    fn random_created_at(rng: &mut StdRng) -> String {
        let hour_edge = base() + ChronoDuration::hours(rng.gen_range(-100..30));
        let t = match rng.gen_range(0..6) {
            0 => hour_edge,
            1 => hour_edge - ChronoDuration::milliseconds(1),
            2 => hour_edge + ChronoDuration::seconds(1),
            _ => base() + ChronoDuration::milliseconds(rng.gen_range(-100 * 3_600_000i64..30 * 3_600_000)),
        };
        match rng.gen_range(0..20) {
            0 => t.to_rfc3339_opts(chrono::SecondsFormat::Secs, false), // "+00:00"
            1 => t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            2 => t.with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap()).to_rfc3339(),
            3 => ["", "2026-12-0", "2026-12-09T1", "garbage"][rng.gen_range(0..4)].to_string(),
            _ => t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        }
    }

    fn insert_random_rows(conn: &Connection, rng: &mut StdRng, n: usize, account_override: Option<&str>) {
        for _ in 0..n {
            conn.execute(
                "INSERT INTO token_deltas
                    (peer_id, account_id, model, session_id, is_subagent,
                     input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                 VALUES (?1, ?2, ?3, 's', ?4, ?5, ?6, ?7, ?8, 0, ?9)",
                params![
                    PEERS[rng.gen_range(0..PEERS.len())],
                    account_override.unwrap_or(ACCOUNTS[rng.gen_range(0..ACCOUNTS.len())]),
                    MODELS[rng.gen_range(0..MODELS.len())],
                    rng.gen_range(0..2i64),
                    rng.gen_range(0..200_000i64),
                    rng.gen_range(0..2_000_000i64),
                    rng.gen_range(0..50_000i64),
                    rng.gen_range(0..40_000i64),
                    random_created_at(rng),
                ],
            )
            .unwrap();
        }
    }

    /// The whole rollup table equals a GROUP BY over the raw rows.
    fn assert_rollup_equals_raw(conn: &Connection) {
        let read = |sql: &str| -> Vec<(String, String, String, String, i64, i64, i64, i64, i64, i64)> {
            let mut stmt = conn.prepare(sql).unwrap();
            let rows = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?, r.get(9)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            rows
        };
        let raw = read(
            "SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent, SUM(input_tokens),
                    SUM(cache_read_tokens), SUM(cache_write_tokens), SUM(output_tokens), COUNT(*)
             FROM token_deltas GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4, 5",
        );
        let rollup = read(
            "SELECT peer_id, account_id, hour, model, is_subagent, input_tokens, cache_read_tokens,
                    cache_write_tokens, output_tokens, row_count
             FROM token_rollup_hourly ORDER BY 1, 2, 3, 4, 5",
        );
        assert!(!raw.is_empty());
        assert_eq!(rollup, raw, "token_rollup_hourly differs from a GROUP BY over token_deltas");
    }

    fn raw_tokens(conn: &Connection, peer: &str, account: &str, since: &str, sub: bool) -> i64 {
        let sql = format!(
            "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), 0)
             FROM token_deltas WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3{}",
            if sub { " AND is_subagent = 1" } else { "" }
        );
        conn.query_row(&sql, params![peer, account, since], |r| r.get(0)).unwrap()
    }

    fn raw_by_model(conn: &Connection, peer: &str, account: &str, since: &str) -> Vec<(String, i64, i64, i64, i64)> {
        let mut stmt = conn
            .prepare(
                "SELECT model, COALESCE(SUM(input_tokens), 0), COALESCE(SUM(cache_read_tokens), 0),
                        COALESCE(SUM(cache_write_tokens), 0), COALESCE(SUM(output_tokens), 0)
                 FROM token_deltas WHERE peer_id = ?1 AND account_id = ?2 AND created_at >= ?3
                 GROUP BY model ORDER BY model",
            )
            .unwrap();
        let rows = stmt
            .query_map(params![peer, account, since], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows
    }

    /// Window starts the budget code could pass: random seconds, and every hour edge (exact, one second either side,
    /// the last second of the hour) across the data, plus starts before and after all of it.
    fn windows(rng: &mut StdRng) -> Vec<String> {
        let fmt = |t: DateTime<Utc>| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut out: Vec<String> = (0..40)
            .map(|_| fmt(base() + ChronoDuration::seconds(rng.gen_range(-110 * 3600i64..35 * 3600))))
            .collect();
        for h in -102i64..32 {
            let edge = base() + ChronoDuration::hours(h);
            out.push(fmt(edge));
            out.push(fmt(edge - ChronoDuration::seconds(1)));
            out.push(fmt(edge + ChronoDuration::seconds(1)));
            out.push(fmt(edge + ChronoDuration::seconds(3599)));
        }
        out.push(fmt(base() - ChronoDuration::days(400)));
        out.push(fmt(base() + ChronoDuration::days(400)));
        out
    }

    fn assert_windows_equal_raw(conn: &Connection, rng: &mut StdRng, accounts: &[&str]) {
        let wins = windows(rng);
        let mut checked = 0;
        for peer in PEERS {
            for &account in accounts {
                for since in &wins {
                    assert!(rollup_hour_bounds(since).is_some(), "{since} should take the rollup path");
                    for sub in [false, true] {
                        assert_eq!(
                            sum_tokens(conn, peer, account, since, sub).unwrap(),
                            raw_tokens(conn, peer, account, since, sub),
                            "sum_tokens {peer}/{account} since {since} subagent_only={sub}"
                        );
                    }
                    let raw = raw_by_model(conn, peer, account, since);
                    assert_eq!(
                        token_sums_by_model(conn, peer, account, since).unwrap(),
                        raw,
                        "per-model sums {peer}/{account} since {since}"
                    );
                    let mut raw_usd = 0.0;
                    for (model, i, cr, cw, o) in &raw {
                        raw_usd += token_cost_usd(peer, model, Some("opus"), *i, *cr, *cw, *o);
                    }
                    let usd = sum_usd(conn, peer, account, since, Some("opus")).unwrap();
                    assert_eq!(usd.to_bits(), raw_usd.to_bits(), "sum_usd {peer}/{account} since {since}");
                    checked += 1;
                }
            }
        }
        assert!(checked > 1000);
    }

    #[test]
    fn rollup_hour_bounds_split_on_the_hour_prefix() {
        assert_eq!(
            rollup_hour_bounds("2026-12-09T17:39:52Z"),
            Some(("2026-12-09T17".to_string(), "2026-12-09T18".to_string()))
        );
        // The bound is a string bound, not a time: "T19" rises to "T1:", which still sorts above every "T19..." value.
        assert_eq!(
            rollup_hour_bounds("2026-12-09T19:00:00Z"),
            Some(("2026-12-09T19".to_string(), "2026-12-09T1:".to_string()))
        );
        assert_eq!(rollup_hour_bounds("2026-12-09T1"), None);
        assert_eq!(rollup_hour_bounds(""), None);
    }

    #[test]
    fn rollup_windows_equal_raw_sums_after_inserts_deletes_and_updates() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("rollup.db")).unwrap();
        let mut rng = StdRng::seed_from_u64(531);
        insert_random_rows(&conn, &mut rng, 3000, None);
        assert_rollup_equals_raw(&conn);
        assert_windows_equal_raw(&conn, &mut rng, &ACCOUNTS);

        // Deletes: a third of the rows, some hours lose every row (their rollup rows must go, not stay at zero).
        conn.execute("DELETE FROM token_deltas WHERE id % 3 = 0", []).unwrap();
        conn.execute(
            "DELETE FROM token_deltas WHERE substr(created_at, 1, 13) IN (SELECT substr(created_at, 1, 13) FROM token_deltas WHERE id % 17 = 1)",
            [],
        )
        .unwrap();
        assert_rollup_equals_raw(&conn);
        let empty: i64 = conn
            .query_row("SELECT COUNT(*) FROM token_rollup_hourly WHERE row_count <= 0", [], |r| r.get(0))
            .unwrap();
        assert_eq!(empty, 0);

        // Updates of every rolled-up column, moving rows across hours, models, accounts and peers.
        conn.execute(
            "UPDATE token_deltas SET created_at = replace(created_at, 'T1', 'T0'), model = 'opus' WHERE id % 5 = 1",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE token_deltas SET account_id = 'a2', peer_id = 'codex', is_subagent = 1 - is_subagent WHERE id % 7 = 2",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE token_deltas SET input_tokens = input_tokens + 7, output_tokens = 0, cache_read_tokens = cache_read_tokens / 2,
                                     cache_write_tokens = 3 WHERE id % 4 = 3",
            [],
        )
        .unwrap();
        // An update that touches no rolled-up column leaves the rollup alone.
        conn.execute("UPDATE token_deltas SET session_id = 'moved', thinking_tokens = 9", []).unwrap();
        insert_random_rows(&conn, &mut rng, 500, None);
        assert_rollup_equals_raw(&conn);
        assert_windows_equal_raw(&conn, &mut rng, &ACCOUNTS);
    }

    #[test]
    fn rollup_follows_the_default_account_migration() {
        let tmp = tempfile::tempdir().unwrap();
        let head = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n\
                    [peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n\n\
                    [peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), head).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let mut rng = StdRng::seed_from_u64(1128);
        insert_random_rows(&conn, &mut rng, 1500, Some("default"));
        conn.execute(
            "UPDATE accounts SET last_checked_at = '2026-12-09T00:00:00Z' WHERE account_id = 'default'",
            [],
        )
        .unwrap();
        assert_rollup_equals_raw(&conn);

        // Named accounts arrive: sync_configured_peers moves every 'default' token row to the first one (a1).
        let named = format!(
            "{head}[[peers.claude.accounts]]\nid = \"a1\"\nplan_usd = 200\n[[peers.claude.accounts]]\nid = \"a2\"\nplan_usd = 200\n\
             [[peers.codex.accounts]]\nid = \"a1\"\nplan_usd = 200\n[[peers.codex.accounts]]\nid = \"a2\"\nplan_usd = 200\n"
        );
        std::fs::write(tmp.path().join("peerswarm.toml"), named).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        crate::db::sync_configured_peers(&conn, &ws).unwrap();

        let left: i64 = conn
            .query_row("SELECT COUNT(*) FROM token_deltas WHERE account_id = 'default'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0, "the account migration should have moved every default row");
        let left_rollup: i64 = conn
            .query_row("SELECT COUNT(*) FROM token_rollup_hourly WHERE account_id = 'default'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left_rollup, 0);
        assert_rollup_equals_raw(&conn);
        insert_random_rows(&conn, &mut rng, 300, None);
        assert_rollup_equals_raw(&conn);
        assert_windows_equal_raw(&conn, &mut rng, &["a1", "a2", "default"]);
    }

    #[test]
    fn list_subagents_keeps_running_first_then_newest_order() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("subagents.db")).unwrap();
        let mut rng = StdRng::seed_from_u64(9367);
        let now = Utc::now();
        for i in 0..400i64 {
            // Distinct last_seen_at values, some of them older than the 10-minute stale cut.
            let seen = (now - ChronoDuration::milliseconds(i * 7_919 % 1_500_000))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            let status = ["running", "running", "completed", "interrupted"][rng.gen_range(0..4)];
            conn.execute(
                "INSERT INTO subagents (id, peer_id, status, started_at, last_seen_at) VALUES (?1, ?2, ?3, ?4, ?4)",
                params![format!("s{i}"), PEERS[(i % 2) as usize], status, seen],
            )
            .unwrap();
        }
        for limit in [1i64, 5, 30, 80, 399, 400, 1000] {
            let got: Vec<String> = list_subagents(&conn, None, limit).unwrap().into_iter().map(|s| s.id).collect();
            let mut stmt = conn
                .prepare(
                    "SELECT id FROM subagents
                     ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, last_seen_at DESC LIMIT ?1",
                )
                .unwrap();
            let want: Vec<String> = stmt
                .query_map(params![limit], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(got, want, "limit {limit}");
        }
        let running: i64 =
            conn.query_row("SELECT COUNT(*) FROM subagents WHERE status = 'running'", [], |r| r.get(0)).unwrap();
        assert!(running > 0 && running < 400, "the fixture needs both groups: {running} running");
    }

    /// Review #1495 finding 6: with many old rows and few or no running ones, each arm must read its own index in order
    /// (the running arm the partial index), never scan the table or sort it.
    #[test]
    fn list_subagents_arms_read_their_indexes_on_a_sparse_fixture() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("sparse.db")).unwrap();
        let now = Utc::now();
        for i in 0..3000i64 {
            let seen = (now - ChronoDuration::seconds(i * 60)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let status = if i == 7 { "running" } else { "completed" };
            conn.execute(
                "INSERT INTO subagents (id, peer_id, status, started_at, last_seen_at) VALUES (?1, 'claude', ?2, ?3, ?3)",
                params![format!("s{i}"), status, seen],
            )
            .unwrap();
        }
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {LIST_SUBAGENTS_ALL_SQL}"))
            .unwrap()
            .query_map(params![80i64], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let plan = plan.join(" | ");
        assert!(plan.contains("USING INDEX idx_subagents_running"), "{plan}");
        assert!(plan.contains("INDEX idx_subagents_seen"), "{plan}");
        assert!(!plan.contains("SCAN subagents |") && !plan.ends_with("SCAN subagents"), "a table scan: {plan}");
        assert_eq!(plan.matches("TEMP B-TREE").count(), 1, "only the outer merge of at most 2 x limit rows may sort: {plan}");
        let got = list_subagents(&conn, None, 3).unwrap();
        assert_eq!(got.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(), ["s7", "s0", "s1"]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #528 (SQLite audit finding 2): the incremental lookup returns the same rows, in the same order, as the full
    /// GROUP BY scan, across new rows, a device that reported only long ago, pruned rows and a device that vanished.
    #[test]
    fn latest_gpus_incremental_matches_the_full_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("gpu.db")).unwrap();
        let add = |host: &str, idx: i64, util: f64, at: &str| {
            conn.execute(
                "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
                 VALUES (?1, ?2, 'GB10', ?3, 1, 2, 40.0, 10.0, ?4)",
                params![host, idx, util, at],
            )
            .unwrap();
        };
        let ids = |v: Vec<GpuSnapshotRecord>| v.into_iter().map(|g| (g.id, g.host, g.gpu_index, g.util_pct)).collect::<Vec<_>>();
        let mut memo = None;
        assert!(latest_gpus_incremental(&conn, &mut memo).unwrap().is_empty());
        add("old-host", 0, 1.0, "2026-11-01T00:00:00Z"); // a straggler: never reports again
        for round in 0..50 {
            for (host, n) in [("raptor", 2), ("dodo", 1), ("maxq", 3)] {
                for idx in 0..n {
                    add(host, idx, round as f64, "2026-12-01T00:00:00Z");
                }
            }
        }
        let check = |memo: &mut Option<GpuLatestMemo>, why: &str| {
            assert_eq!(ids(latest_gpus_incremental(&conn, memo).unwrap()), ids(latest_gpus_full(&conn).unwrap()), "{why}");
        };
        check(&mut memo, "first call (full scan)");
        assert_eq!(latest_gpus_full(&conn).unwrap().len(), 7);
        let through = memo.as_ref().unwrap().through;
        add("raptor", 1, 99.0, "2026-12-01T00:01:00Z");
        add("kakapo", 0, 5.0, "2026-12-01T00:01:00Z"); // a new device
        check(&mut memo, "after new rows");
        assert!(memo.as_ref().unwrap().through > through, "only the new rows were read");
        check(&mut memo, "no change");
        // Prune the newest row of one device: the memo must notice and rebuild.
        conn.execute("DELETE FROM gpu_snapshots WHERE id = (SELECT MAX(id) FROM gpu_snapshots WHERE host = 'dodo')", []).unwrap();
        check(&mut memo, "after pruning a remembered row");
        // The 7-day prune removes the straggler completely.
        conn.execute("DELETE FROM gpu_snapshots WHERE created_at < '2026-11-20T00:00:00Z'", []).unwrap();
        check(&mut memo, "after the straggler was pruned");
        assert!(latest_gpus_full(&conn).unwrap().iter().all(|g| g.host != "old-host"));
        // Another database never reuses this memo.
        let other = crate::db::open_db(&tmp.path().join("other.db")).unwrap();
        assert!(latest_gpus_incremental(&other, &mut memo).unwrap().is_empty());
        check(&mut memo, "back on the first database");
    }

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
        let working = "❯\u{a0}\n────────\n  person@host:/example/project\n  ⏵⏵ bypass permissions on · 10 background tasks · ⧉ 13 · esc to interrupt · …\n  ● main\n  ◯ general-purpose  Example helper one fi… 4h 36m 16s · ↓ 371.9k tokens\n  ◯ general-purpose  waiting on 3 shells, 1 subagent · Example two …\n  ◯ general-purpose  Running an example ch…    30m 16s · ↓ 762.0k tokens\n";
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
        // Nested-task badge `(+N)` on a Claude helper row (real 80x50 idle screen):
        //   ◯ general-purpose (+1)  Waiting on combined ma… 2h 28m 32s · ↓ 343.0k tokens
        let nested = more.replace(
            "  ◯ general-purpose  Example two…",
            "  ◯ general-purpose (+1)  Example two…",
        );
        assert_eq!(read(&nested), read(&idle));
        assert_eq!(read(&nested.replace("(+1)", "(+12)")), read(&idle));
        // Switching and relaunch never accept these screens.
        for screen in [&idle, &more, &nested] {
            assert!(!tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", screen).unwrap());
        }
        for (why, refused) in [
            ("zero nested badge", more.replace("  ◯ general-purpose  Example two…", "  ◯ general-purpose (+0)  Example two…")),
            ("nested badge asking permission", nested.replace("Example two…", "needs permission…")),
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

        // Exact 80x50 live layout observed when Claude had a nested `(+1)` helper row without `⧉ N`:
        let live_nested_sample = concat!(
            "  Example summary output.\n\n",
            "✻ Waiting for 5 background agents to finish\n\n",
            "❯ You have 6 unread peerswarm message(s). Run peerswarm mail inbox --peer\n",
            "  claude --unread.\n\n",
            "  Ran 2 shell commands\n",
            "  ⎿ \u{a0}Resuming agent aff644d\n\n",
            "● Done dispatching follow-ups.\n\n",
            "✻ Waiting for 6 background agents to finish\n\n",
            "─────────────────────────────────────────────────────────────── cuteafd-claude ─\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  person@host:/home/person/Developer/project\n",
            "  ⏵⏵ bypass permissions on · 12 background tasks · ← 1 agent · ↓ to manage\n\n",
            "  ● main\n",
            "  ◯ general-purpose       Checking final SM121 m…  3h 51m 1s · ↓ 395.3k tokens\n",
            "  ◯ general-purpose (+1)  Waiting on combined ma… 2h 28m 32s · ↓ 343.0k tokens\n",
            "  ◯ general-purpose       Waiting on maxq CPU ga… 1h 41m 59s · ↓ 170.1k tokens\n",
            "  ◯ general-purpose       waiting on 1 shell · #452 duel organizer bench + b…\n",
            "  ◯ general-purpose       Listing hot SASS in fi… 1h 17m 30s · ↓ 441.7k tokens\n",
            "  ↓ 2 more\n",
        );
        assert!(
            read(live_nested_sample).is_some(),
            "exact live 80x50 Claude layout with (+1) helper row must pass usage_read_screen"
        );
        assert!(
            !tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", live_nested_sample).unwrap(),
            "live layout with active helper rows must still refuse guarded relaunch"
        );
    }

    /// #131: real 50-row idle Claude screen with shells still running (08:39:50Z sample).
    /// Usage checks must read it (and its singular form), while account switching must still refuse it.
    #[test]
    fn usage_read_accepts_claude_idle_shells_sample_while_switch_refuses() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let sample = concat!(
            "  Example text\n  Example text\n  Example text\n  Example text\n\n",
            "  Example text\n  Example text\n  Example text\n  Example text\n\n",
            "  Example text\n  Example text\n  Example text\n\n  Example text\n\n",
            "  Example text\n  Example text\n\n  Example text\n\n",
            "● Example message\n  Example text\n  Example text\n\n",
            "  Example text\n  Example text\n  Example text\n  Example text\n\n",
            "✻ Waiting for 1 background agent to finish\n\n",
            "● Example message\n  Example text\n\n",
            "● Example message\n  Example text\n  Example text\n  Example text\n\n",
            "✻ Sautéed for 35s · done 4:36 PM · 3 shells still running\n",
            "                                         ✔ Update installed · restart to apply\n",
            "─────────────────────────────────────────────────────────────── example-sessio ─\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  person@host:/example/project\n",
            "  ⏵⏵ bypass permissions on · 3 shells · ⧉ 13 · ← 1 agent · ↓ to manage\n\n",
            "  ● main\n",
            "  ◯ general-purpose  waiting on 3 shells · Example helper …\n",
        );
        assert_eq!(sample.lines().count(), 50);
        let read = |s: &str| tmux::usage_read_screen("claude", s);
        let switch_ok = |s: &str| tmux::no_work_to_interrupt_proven(&conn, "claude", "claude", s).unwrap();
        let bg_work = |s: &str| tmux::peer_has_background_work(&conn, "claude", s).unwrap();

        let singular = sample
            .replace("3 shells still running", "1 shell still running")
            .replace("· 3 shells ·", "· 1 shell ·")
            .replace("waiting on 3 shells", "waiting on 1 shell");
        let bg_tasks = sample.replace("· 3 shells ·", "· 14 background tasks ·");
        let plain_no_done = concat!(
            "  Example output\n",
            "✻ Crunched for 23s · 2 shells still running\n",
            "────────────────────────────────────────────────────────────────\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────\n",
            "  ⏵⏵ bypass permissions on (shift+tab to cycle)\n",
        );
        let plain_singular = plain_no_done.replace("2 shells still running", "1 shell still running");

        // Same screen: usage read is allowed, while switching and background-work detection strictly refuse.
        for (name, screen) in [
            ("08:39:50Z sample", sample),
            ("singular form", singular.as_str()),
            ("background tasks footer", bg_tasks.as_str()),
            ("finished line with 2 shells and plain footer", plain_no_done),
            ("finished line with 1 shell and plain footer", plain_singular.as_str()),
        ] {
            assert!(read(screen).is_some(), "{name}: usage read must accept\n{screen}");
            assert!(!switch_ok(screen), "{name}: account switch must refuse\n{screen}");
            assert!(bg_work(screen), "{name}: background_work_detected must stay true\n{screen}");
        }

        // Changing shell count in the footer or helper row keeps the stripped screen identical; text above the prompt differs.
        assert_eq!(
            read(sample),
            read(&sample.replace("· 3 shells ·", "· 1 shell ·").replace("waiting on 3 shells", "waiting on 1 shell")),
        );
        assert_ne!(read(sample), read(&sample.replace("● Example message", "● Newer message")));

        // The real row shows `:/`. No real screen has shown `:~/`, so every check refuses it.
        let abs_idle = concat!(
            "  Done.\n",
            "────────────────────────────────────────────────────────────────\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────\n",
            "  person@host:/example/project\n",
            "  ⏵⏵ bypass permissions on · ⧉ 13\n",
        );
        let tilde_idle = abs_idle.replace(":/example/project", ":~/example");
        assert!(read(abs_idle).is_some() && tmux::idle_footer_proven("claude", abs_idle) && switch_ok(abs_idle));
        assert!(read(&tilde_idle).is_none() && !tmux::idle_footer_proven("claude", &tilde_idle) && !switch_ok(&tilde_idle));

        for (why, refused) in [
            ("live spinner", sample.replace("✻ Sautéed for 35s · done 4:36 PM · 3 shells still running", "✻ Churning… (12s · ↓ 3.1k tokens)")),
            ("esc to interrupt cut off", sample.replace("← 1 agent · ↓ to manage", "esc to interrupt · …")),
            ("esc to interrupt full", sample.replace("← 1 agent", "esc to interrupt")),
            ("approval prompt above", sample.replace("✻ Sautéed for 35s · done 4:36 PM · 3 shells still running", "Permission required: press enter to confirm")),
            ("helper asks approval", sample.replace("waiting on 3 shells", "needs approval")),
            ("draft", sample.replace("❯\u{a0}", "❯\u{a0}half a message")),
            ("wrong footer order", sample.replace("3 shells · ⧉ 13 · ← 1 agent", "← 1 agent · 3 shells · ⧉ 13")),
            ("unknown text after still running", sample.replace("3 shells still running", "3 shells still running now")),
            ("extra separator after still running", sample.replace("3 shells still running", "3 shells still running · extra")),
            ("ellipsis after still running", sample.replace("3 shells still running", "3 shells still running…")),
            ("zero shells on finished line", sample.replace("3 shells still running", "0 shells still running")),
            ("leading zero on finished line", sample.replace("3 shells still running", "03 shells still running")),
            ("singular count with plural on finished line", sample.replace("3 shells still running", "1 shells still running")),
            ("plural count with singular on finished line", sample.replace("3 shells still running", "2 shell still running")),
            ("non-shell still running", sample.replace("3 shells still running", "3 background tasks still running")),
            ("missing still running", sample.replace("3 shells still running", "3 shells")),
            ("zero shells in footer", sample.replace("· 3 shells ·", "· 0 shells ·")),
            ("leading zero in footer", sample.replace("· 3 shells ·", "· 03 shells ·")),
            ("singular count with plural in footer", sample.replace("· 3 shells ·", "· 1 shells ·")),
            ("plural count with singular in footer", sample.replace("· 3 shells ·", "· 2 shell ·")),
        ] {
            assert!(read(&refused).is_none(), "usage must refuse: {why}\n{refused}");
            assert!(!switch_ok(&refused), "switch must refuse: {why}\n{refused}");
        }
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
        let codex_modal = concat!(
            "› Subagent(s) completed while idle: qwen4_reference_cpu.\n\n",
            "  >_ Session status                                                   v0.174.0\n\n",
            "   Overview   Configuration   Session\n\n",
            "  Model:               GPT-6.2-Sol (reasoning high, summaries auto)\n",
            "  Weekly limit:        [██████████████████░░] 88% left\n",
            "                       (resets 4:00 PM on 10 Dec)\n",
            "  Credits:             56777 credits\n\n",
            "  ←/→ tabs · ↑/↓/j/k select · c copy all · u usage settings · esc close\n",
        );
        let codex_legacy = "› /status\n  >_ OpenAI Codex (v0.172.0)\n  Weekly limit: [████████░░] 88% left\n";
        let cases = [
            ("claude open, below an old message", "claude", claude.to_string(), false, true),
            ("claude closed: its real empty prompt (e2 9d af c2 a0) is back", "claude", format!("{claude}❯\u{a0}\n"), false, false),
            ("claude closed: its empty prompt with a plain space", "claude", format!("{claude}❯ \n"), false, false),
            ("claude closed: a suggestion is in its prompt", "claude", format!("{claude}❯\u{a0}Try \"write a test\"\n"), false, false),
            ("claude, another screen", "claude", "  Pick a theme\n".to_string(), false, false),
            ("claude open, in copy mode", "claude", claude.to_string(), true, false),
            ("codex v0.174.0 modal open, below an old › user turn", "codex", codex_modal.to_string(), false, true),
            ("codex closed: placeholder prompt is back", "codex", format!("{codex_modal}› Ask Codex to do anything\n"), false, false),
            ("codex closed: plain empty prompt is back", "codex", format!("{codex_modal}› \n"), false, false),
            ("codex working: footer shows esc to interrupt", "codex", format!("{codex_modal}  ← for agents · esc to interrupt\n"), false, false),
            ("codex working: spinner shows esc to interrupt)", "codex", format!("{codex_modal}• Working (12s • esc to interrupt)\n"), false, false),
            ("codex legacy inline /status card (no modal)", "codex", codex_legacy.to_string(), false, false),
            ("codex modal open, in copy mode", "codex", codex_modal.to_string(), true, false),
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
        assert!(!tmux::send_escape_to_usage_screen("claude", &old).unwrap(), "respawned pane");
        // A pane that does not exist. tmux gives no error here, so the process ID check is what refuses.
        assert!(tmux::pane_ready_for_keys("no-such-session:pane").is_none());
        for pid in [1, new.pid] {
            let gone = tmux::send_escape_to_usage_screen(
                "claude",
                &PaneProcess {
                    id: "%999999".into(),
                    pid,
                    identity: tmux::PaneIdentity { id: "%999999".into(), ..new.identity.clone() },
                },
            );
            assert!(matches!(gone, Ok(false)), "a pane that is gone, pid {pid}: {gone:?}");
        }
    }

    /// #141: agy's usage screen is known only by its whole layout, with no prompt below its heading.
    #[test]
    fn agys_usage_screen_needs_its_whole_layout() {
        let rule = "─".repeat(80);
        let keys = "  ↑/↓ Scroll · pgup/pgdown Page · ctrl+end Bottom · ctrl+home Top · esc Close";
        let panel = format!("└ Models & Quota\n\nGEMINI MODELS\n  Weekly Limit Remaining\n    [░░░░░░░░░░] 0.00%\n\n{keys}\n");
        let box_ = format!("{rule}\n>\n{rule}\n");
        for status in ["? for shortcuts    Gemini 4 Neon · high", "esc to cancel    Gemini 4 Neon · high", "Gemini 4 Neon · high", ""] {
            let open = agy_usage_screen(&format!("  Text\n{box_}{panel}{status}\n")).unwrap();
            assert_eq!((open.heading, open.keys, open.prompt, open.text.as_str()), (5, 11, 3, panel.trim_end()), "{status}");
            assert_eq!(open.working, status.starts_with("esc to cancel"), "{status}");
            assert!(!agy_usage_screen_closed(&format!("  Text\n{box_}{panel}{status}\n")));
        }
        for (working, screen) in [
            (true, format!("⣯  Example...\n{box_}{panel}Gemini 4 Neon\n")),
            (false, format!("  Mail: it says \"esc to cancel\" while it works\n{box_}{panel}? for shortcuts    Gemini 4 Neon · high\n")),
            (true, format!("  Mail: it says \"esc to cancel\" while it works\n{box_}{panel}esc to cancel    Gemini 4 Neon · high\n")),
            (true, format!("{box_}{panel}  ● Agent(self: Example Helper)  Generating · 5s\n")),
            (false, format!("{box_}{}", panel.replace("GEMINI MODELS", "⣯ Loading..."))), // its own text
            (false, format!("{box_}{panel}? for shortcuts    Gemini 4 Neon · high · 1 task(s) · /tasks\n")),
        ] { assert_eq!(agy_usage_screen(&screen).unwrap().working, working, "{screen}"); }
        for (above, rows) in [(String::new(), (1, 7, 0)), (format!("{rule}\n"), (2, 8, 0)), (format!(">\n{rule}\n"), (3, 9, 1))] { // the top is cut off
            let open = agy_usage_screen(&format!("{above}{panel}")).unwrap();
            assert_eq!((open.heading, open.keys, open.prompt), rows);
        }
        for (why, screen) in [
            ("a prompt below it: quoted in chat", format!("{panel}{box_}? for shortcuts\n")),
            ("the same, with a quoted box", format!("{box_}{panel}{box_}? for shortcuts\n")),
            ("a draft below it", format!("{panel}{rule}\n> half a message\n{rule}\n")),
            ("a draft above it", format!("{rule}\n> half a message\n{rule}\n{panel}")),
            ("a draft of only punctuation above it", format!("{rule}\n> ...\n{rule}\n{panel}")),
            ("no box directly above it", format!("{box_}  text\n{panel}")),
            ("only part of a box above it", format!("  text\n>\n{rule}\n{panel}")),
            ("two headings", format!("└ Models & Quota\n{box_}{panel}")),
            ("two rows of keys", format!("{keys}\n{box_}{panel}")),
            ("another empty prompt", format!(">\n{box_}{panel}")),
            ("no row of keys", format!("{box_}{}", panel.replace(keys, "  text"))),
            ("another heading", format!("{box_}{}", panel.replace("└ Models", "├ Models"))),
            ("text after it", format!("{box_}{panel}a\nb\nc\nd\ne\n")),
            ("question", format!("{box_}{panel}Permission required: press enter to confirm\n")),
        ] {
            assert!(agy_usage_screen(&screen).is_none(), "{why}:\n{screen}");
        }
        // Closed: idle or working, with old text only above the box.
        for status in ["? for shortcuts    Gemini 4 Neon · high", "esc to cancel    Gemini 4 Neon · high"] {
            assert!(agy_usage_screen_closed(&format!("{panel}{box_}{status}\n")), "{status}");
        }
        assert!(!agy_usage_screen_closed(&format!("{box_}  Weekly Limit Remaining\n")), "old text below the box");
        assert!(!agy_usage_screen_closed("  text\n"), "no box");
        // Without Gemini's own heading, the other group's value is never used.
        assert_eq!(agy_screen_reading(&panel, Utc::now()).unwrap().weekly_remaining_pct, Some(0.0));
        for cut in ["  Text", "CLAUDE AND GPT MODELS"] { assert!(agy_screen_reading(&panel.replace("GEMINI MODELS", cut), Utc::now()).is_none(), "{cut}"); }
        assert!(agy_screen_reading(&panel.replace("GEMINI MODELS", "CLAUDE AND GPT MODELS\nGEMINI MODELS"), Utc::now()).is_none());
    }

    /// #141: tmux sends agy's Escape only if each of the three rows is where the last look saw it.
    #[test]
    fn agys_escape_needs_the_same_rows_pane_and_process() {
        let mut scratch = tmux::ScopedTestTmuxSocket::new().unwrap();
        scratch.preflight_start_scratch_server("agy-rows-sentinel").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let rule = "─".repeat(80);
        let (screen, keys) = (tmp.path().join("screen"), tmp.path().join("keys"));
        std::fs::write(&screen, format!("  Text\n{rule}\n>\n{rule}\n└ Models & Quota\n\n  ↑/↓ Scroll · pgup/pgdown Page · esc Close\nGemini 4 Neon")).unwrap();
        std::fs::write(&keys, "").unwrap();
        scratch.track_session("agy-rows");
        let run = |args: &[&str]| assert!(Command::new("tmux").arg("-S").arg(scratch.socket_path()).args(args).status().unwrap().success(), "{args:?}");
        let script = format!("stty -icanon -echo; cat '{}'; exec dd of='{}' bs=1 2>/dev/null", screen.display(), keys.display());
        run(&["new-session", "-d", "-x", "80", "-y", "24", "-s", "agy-rows", "-n", "pane", &script]);
        thread::sleep(Duration::from_millis(500));
        let pane = tmux::pane_ready_for_keys("agy-rows:pane").unwrap();
        let open = agy_usage_screen(&tmux::screen_rows_if_ready(&pane).unwrap().unwrap()).unwrap();
        assert_eq!((open.heading, open.keys, open.prompt), (5, 7, 3));
        let other = PaneProcess { pid: pane.pid + 1, ..pane.clone() };
        assert!(tmux::screen_rows_if_ready(&other).unwrap().is_none());
        for (why, p, heading, keys, prompt) in [("process", &other, 5, 7, 3), ("heading", &pane, 6, 7, 3), ("keys", &pane, 5, 8, 3), ("prompt", &pane, 5, 7, 0)] {
            assert_eq!(tmux::close_agy_usage_screen(p, heading, keys, prompt).unwrap(), tmux::AgyEscape::Moved, "{why}");
        }
        run(&["copy-mode", "-t", "agy-rows"]);
        assert_eq!(tmux::close_agy_usage_screen(&pane, 5, 7, 3).unwrap(), tmux::AgyEscape::Moved, "copy mode");
        run(&["send-keys", "-X", "-t", "agy-rows", "cancel"]);
        thread::sleep(Duration::from_millis(300));
        assert_eq!(std::fs::read(&keys).unwrap(), Vec::<u8>::new());
        // Only tmux's own check is used here. Work in the status row refuses, at its end or its start, even below a
        // quote. The quote alone, with the real idle status row, does not.
        let tty = Command::new("tmux").arg("-S").arg(scratch.socket_path()).args(["display-message", "-p", "-t", "agy-rows:pane", "#{pane_tty}"]).output().unwrap();
        let mut tty = std::fs::OpenOptions::new().write(true).open(String::from_utf8_lossy(&tty.stdout).trim()).unwrap();
        for (draw, want, sent) in [
            ("  Esc to cancel", tmux::AgyEscape::Working, Vec::<u8>::new()),
            ("\x1b[3;1H> ...\x1b[8;1H\x1b[2K? for shortcuts", tmux::AgyEscape::Moved, vec![]), // a draft
            ("\x1b[3;1H\x1b[2K>\x1b[1;1H  Mail: it says \"esc to cancel\"\x1b[8;1H\x1b[2K? for shortcuts    Gemini 4 Neon", tmux::AgyEscape::Sent, vec![0x1b]),
            ("\x1b[8;1H\x1b[2K  ● [10:48:40] 33m timer running", tmux::AgyEscape::Working, vec![0x1b]),
            ("\x1b[8;1H\x1b[2Kesc to cancel    Gemini 4 Neon", tmux::AgyEscape::Working, vec![0x1b]),
        ] {
            std::io::Write::write_all(&mut tty, draw.as_bytes()).unwrap();
            thread::sleep(Duration::from_millis(300));
            assert_eq!(tmux::close_agy_usage_screen(&pane, 5, 7, 3).unwrap(), want, "{draw:?}");
            thread::sleep(Duration::from_millis(300));
            assert_eq!(std::fs::read(&keys).unwrap(), sent, "{draw:?}");
        }
    }

    /// #142: agy's helpers, read from its screen. Blank rows at the very end must not push helper rows out of the 35
    /// lines that are read, or helpers that still run are saved as completed. In each case, the same text must give the
    /// same records at 24 and 50 rows. Every helper was saved an hour ago.
    #[test]
    fn agy_helper_records_are_the_same_with_blank_rows_at_the_end() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        conn.execute("INSERT INTO peers(id,vendor,role) VALUES('agy','google','master')", []).unwrap();
        let rule = "────────────────";
        let row = |n: &str| format!("  ● Agent(self: Example Helper {n})  Generating · 4h44m3s\n");
        let read = |saved: &[(&str, &str)], older: &str, rows: &str, footer: &str| {
            let text = format!("{older}{rule}\n>\n{rule}\n{rows}{rule}\n? for shortcuts      Gemini 4 Neon · high{footer}\n");
            let [a, b] = [24, 50].map(|height| {
                conn.execute("DELETE FROM subagents", []).unwrap();
                let hour_ago = (Utc::now() - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                for (n, status) in saved {
                    conn.execute("INSERT INTO subagents(id,peer_id,name,status,started_at,last_seen_at,ended_at) VALUES(?1,'agy',?2,?3,?4,?4,CASE WHEN ?3='completed' THEN ?4 END)",
                        params![n, format!("Example Helper {n}"), status, hour_ago]).unwrap();
                }
                sync_agy_pane_subagents(&conn, "agy", &format!("{text}{}", "\n".repeat(height - text.lines().count()))).unwrap();
                let mut stmt = conn.prepare("SELECT id || ' ' || status || CASE WHEN ended_at IS NULL THEN '' ELSE ' ended' END FROM subagents ORDER BY id").unwrap();
                let records: Vec<String> = stmt.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect();
                records.join(", ")
            });
            assert_eq!(a, b, "24 and 50 rows differ:\n{text}");
            b
        };
        let older = |lines: usize| "  older output\n".repeat(lines);
        let (three, shown) = ([("A", "running"), ("B", "running"), ("C", "running")], ["A", "B", "C"].map(row).concat());
        let running = "A running, B running, C running";
        for lines in 1..=16 { // 10 and 11 are the two that failed
            assert_eq!(read(&three, &older(lines), &shown, " · 3 subagent(s)"), running, "{lines} lines");
        }
        // Helpers already saved as completed by mistake: the same records go back to running, and none is added.
        assert_eq!(read(&[("A", "completed"), ("B", "completed"), ("C", "completed")], &older(10), &shown, " · 3 subagent(s)"), running);
        // A finished helper with no row stays finished, and rows with blank rows between them are all read.
        let finished = [("A", "running"), ("B", "running"), ("C", "running"), ("D", "completed")];
        assert_eq!(read(&finished, &older(8), &shown, " · 3 subagent(s)"), format!("{running}, D completed ended"));
        assert_eq!(read(&three, &older(8), &["A", "B", "C"].map(row).join("\n\n"), " · 3 subagent(s)"), running);
        // A row that is cut off is not a helper, so nothing is guessed from it. That is as before.
        let cut = format!("{}  ● Agent(self: Example Hel\n", ["A", "B"].map(row).concat());
        assert_eq!(read(&three, &older(8), &cut, " · 3 subagent(s)"), "A running, B running, C completed ended");
        // More in the footer than on the screen: none is added. (A saved helper with no row is marked completed. That is
        // an existing problem at any height, and not changed here.)
        assert_eq!(read(&three, &older(8), &shown, " · 5 subagent(s)"), running);
        let five = [("A", "running"), ("B", "running"), ("C", "running"), ("D", "running"), ("E", "running")];
        assert_eq!(read(&five, &older(8), &shown, " · 5 subagent(s)"), format!("{running}, D completed ended, E completed ended"));
        // No rows, only a count: nothing changes (both agy 1.5.x `subagent(s)` and 1.6.6+ `subagents · /agents`).
        assert_eq!(read(&three, &older(8), "", " · 3 subagent(s)"), running);
        assert_eq!(read(&three, &older(8), "", " · 3 subagents · /agents · AI Credits: 4511"), running);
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
            assert_eq!(tail_codex_jsonl(&conn, "codex", "default", &path, &|s| s.to_string()).unwrap().2, 1, "{limits}");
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
    fn an_agy_limit_with_no_value_never_uses_another_limits_value() {
        let now = at(5);
        // (what, reading, weekly, 5-hour)
        for (name, parsed, weekly, five_hour) in [
            ("agy: no weekly value", parse_agy_usage("Models & Quota\nGEMINI MODELS\nWeekly Limit Remaining\nFive Hour Limit Remaining\n[██░] 72.25%\n", now), None, Some(72.25)),
            ("agy: no 5-hour value", parse_agy_usage("Models & Quota\nGEMINI MODELS\nWeekly Limit Remaining\n[██░] 61.5%\nFive Hour Limit Remaining\nCLAUDE AND GPT MODELS\nWeekly Limit Remaining\n[░░░] 9%\n", now), Some(61.5), None),
            ("agy: the other models first", parse_agy_usage("CLAUDE AND GPT MODELS\nWeekly Limit Remaining\n[░░░] 9%\nGEMINI MODELS\nFive Hour Limit Remaining\n[██░] 72.25%\n", now), None, Some(72.25)),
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
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(crate::db::SCHEMA_VERSION));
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

    // ---- agy's and Claude's credits (items #132 and #146). Every amount, account and screen here is made up. ----

    fn balance(screen: &str) -> Option<u64> {
        match agy_footer_credits(screen, at(5))? { PaidReading::Balance { amount, .. } => Some(amount), other => panic!("{other:?}") }
    }
    fn agy_paid(amount: u64, source: &str, hours: i64) -> PaidReading { agy_balance(amount, source, at(hours)) }
    /// A Claude /usage screen at 80 columns, in the layout of the text TJ sent, with made-up values.
    fn claude_screen(credits: &str) -> String {
        format!("  Current week (all models)\n  100% used\n  Usage credits\n  ███ 89% used\n  $88 / $99 spent\n   Settings  Status   Config   Usage   Stats\n
   Current session\n   ██                         12% used\n   Resets 5pm (Asia/Taipei)\n
   Current week (all models)\n   ████████                   40% used\n   Resets Dec 5, 10am (Asia/Taipei)\n
   Current week (Fable)\n   ██████                     30% used\n   Resets Dec 5, 9:59am (Asia/Taipei)\n
   What's contributing to your usage?\n   Approximate · sessions on this computer only\n\n{credits}\n   Session\n   Estimated cost:         $0.2087\n")
    }
    fn spending(credits: &str) -> Option<(f64, f64, Option<String>)> {
        match claude_spending(&claude_screen(credits), at(5))? {
            PaidReading::Spending { spent, limit, reset_at, unit, source, observed_at } => {
                assert_eq!((unit.as_str(), source.as_str(), Some(observed_at)), ("USD", "usage_cmd", iso(5)));
                Some((spent, limit, reset_at))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn agy_credits_come_only_from_its_credits_section() {
        let credits = |screen: &str| agy_screen_credits(screen, at(5));
        let text = AGY_ZERO_SCREEN.split("\nesc to cancel").next().unwrap();
        let reading = agy_screen_reading(text, at(5)).unwrap();
        assert_eq!(reading.paid, Some(agy_paid(12345, "usage_cmd", 5)));
        assert_eq!((reading.weekly_remaining_pct, reading.five_hour_remaining_pct, reading.credits_balance), (Some(0.0), None, None), "0% weekly with credits left");
        for (shown, amount) in [("17,136", 17136), ("0", 0), ("1,234,567", 1234567)] {
            assert_eq!(credits(&text.replace("12345", shown)), Some(agy_paid(amount, "usage_cmd", 5)), "{shown}");
        }
        for (name, screen) in [
            ("no amount", text.replace("  Available AI Credits: 12345\n", "")),
            ("no section", text.replace("MODEL CREDITS\n", "")),
            ("above the section", text.replace("MODEL CREDITS\n", "").replace("GEMINI MODELS\n", "MODEL CREDITS\n\nGEMINI MODELS\n")),
            ("two amounts", text.replace("Credits: 12345", "Credits: 12345\n  Available AI Credits: 7")),
            ("wrong commas", text.replace("12345", "1234,5")),
            ("cut off", text.replace("12345", "12345…")),
            ("too large to be exact", text.replace("12345", "9007199254740993")),
        ] {
            assert_ne!(screen, text, "{name}");
            assert_eq!(credits(&screen), None, "{name}");
            let quota = agy_screen_reading(&screen, at(5)).unwrap();
            assert_eq!((quota.weekly_remaining_pct, quota.five_hour_remaining_pct), (Some(0.0), None), "{name}: the quota stays the same");
        }
    }

    #[test]
    fn agys_footer_counts_only_below_its_empty_prompt_box() {
        let rule = "─".repeat(40);
        let footer = "? for shortcuts    Gemini 4 Neon · high · 1 task(s) · /tasks · AI Credits: 17136";
        let screen = format!("Working…\n{rule}\n>\n{rule}\n{footer}\n\n");
        let rows = |r: &str| screen.replace(&format!(">\n{rule}\n"), &format!(">\n{rule}\n{r}{rule}\n"));
        for (name, valid) in [("as shown", screen.clone()), ("commas", screen.replace("17136", "17,136")),
            ("another model", screen.replace("Gemini 4 Neon · high", "Gemini 3.5 Flash-Lite · medium")),
            ("working", screen.replace("? for shortcuts", "esc to cancel       ")),
            ("no tasks", screen.replace(" · 1 task(s) · /tasks", "")),
            ("a helper", screen.replace("1 task(s) · /tasks", "1 subagent(s)")),
            ("agy 1.6.6 plural subagents + /agents", screen.replace("Gemini 4 Neon · high · 1 task(s) · /tasks", "Gemini Neon · xhigh · 3 subagents · /agents")),
            ("agy 1.6.6 working + singular subagent + /agents", screen.replace("? for shortcuts    Gemini 4 Neon · high · 1 task(s) · /tasks", "esc to cancel     Gemini Neon · xhigh · 1 subagent · /agents")),
            ("a background row", rows("● [10:48:40] 33m timer running\n")),
            ("two background rows", rows("  ● Agent(self: Example) · Generating\n● [10:48:40] 33m timer running\n"))] {
            assert_eq!(balance(&valid), Some(17136), "{name}");
        }
        assert_eq!(balance(&screen.replace("17136", "0")), Some(0), "a real 0");
        for (name, unknown) in [("no credits", screen.replace(" · AI Credits: 17136", "")), ("no model", screen.replace("Gemini 4 Neon", "")),
            ("extra text", screen.replace(" · high", " · high · extra")), ("wrong commas", screen.replace("17136", "17,13")),
            ("cut off", screen.replace("AI Credits: 17136", "AI Cred…")), ("wrapped", screen.replace(" · AI Credits:", "\nAI Credits:")),
            ("a draft", screen.replace("\n>\n", "\n> a draft\n")), ("text between", rows("some text\n")),
            ("above the box", format!("{footer}\n{rule}\n>\n{rule}\n")), ("text below", format!("{screen}new text")),
            ("alone", footer.to_string()), ("agy's usage screen", AGY_ZERO_SCREEN.to_string())] {
            assert_eq!(balance(&unknown), None, "{name}");
        }
    }

    #[test]
    fn claude_spending_comes_only_from_its_own_section_and_never_changes_quota() {
        let section = |bar: &str, amounts: &str| format!("   Usage credits\n   {bar}\n   {amounts}\n");
        let reset = Some("2026-12-31T16:00:00Z".to_string());
        for (bar, amounts, want) in [
            ("░░░░ 0% used", "$0 / $50 spent · Resets Jan 1, 2027 (Asia/Taipei)", (0.0, 50.0, reset.clone())),
            ("                     12% used", "$6.05 / $1,250.50 spent · Resets Jan 1, 2027 (Asia/Taipei)", (6.05, 1250.5, reset)),
            ("███ 105% used", "$52.5 / $50 spent", (52.5, 50.0, None)),
            ("███ 12% used", "$6 / $50 spent · Resets Jan 1, 2027 (America/New_York)", (6.0, 50.0, None)),
            ("███ 12% used", "$6 / $50 spent · Resets soon", (6.0, 50.0, None)),
        ] {
            assert_eq!(spending(&section(bar, amounts)), Some(want), "{amounts}");
        }
        for (bar, amounts) in [("███ 12% used", "$6 spent"), ("███ 12% used", "€6 / €50 spent"), ("███ 12% used", "$1,23 / $50 spent"),
            ("███ 12% used", "$6 / $50.333 spent"), ("███ 12% used", "$6 / $5…"), ("no bar", "$6 / $50 spent"), ("", "")] {
            assert_eq!(spending(&section(bar, amounts)), None, "{amounts}");
        }
        assert_eq!(spending(""), None, "only the text above the usage screen has a credits section");
        let cut = claude_screen("").lines().take(20).collect::<Vec<_>>().join("\n");
        assert_eq!(claude_spending(&cut, at(5)), None, "a short screen");

        // The credits percentage is never a quota value, and credits are never the old balance.
        let quota = |screen: &str| parse_claude_usage(screen, at(5)).map(|p| (p.weekly_remaining_pct, p.five_hour_remaining_pct, p.credits_balance));
        let tabs = "   Settings  Status   Config   Usage   Stats\n";
        let own = |screen: &str| format!("{tabs}{}", screen.split_once(tabs).unwrap().1);
        let with = own(&claude_screen(&section("███ 100% used", "$50 / $50 spent")));
        assert_eq!(quota(&with), Some((Some(60.0), Some(88.0), None)));
        assert_eq!(quota(&with), quota(&own(&claude_screen(""))), "the same quota with and without credits");
        let read = new_usage_reading("claude", "❯ ", &with, at(5)).unwrap();
        assert!(matches!(read.paid, Some(PaidReading::Spending { spent, limit, reset_at: None, .. }) if (spent, limit) == (50.0, 50.0)));
        assert_eq!((read.weekly_remaining_pct, read.secondary_pool_remaining_pct), (Some(60.0), Some(70.0)), "one screen: weekly, Fable and credits");
        for heading in ["Extra usage", "Current week (Fable)", "Current week (all models)"] { // only its own heading
            assert_eq!(claude_spending(&with.replace("Usage credits", heading), at(5)), None, "{heading}");
        }
    }

    #[test]
    fn saved_rows_never_mix_peers_accounts_or_values() {
        let names = ["a", "b", "a,b", "a\",\"b", "a\"", "", "[\"a\"]", "weekly", "A"];
        let mut keys = Vec::new();
        for peer in names {
            for account in names {
                keys.push(paid_key(peer, account));
                for value in ["weekly", "five_hour", "credits"] { keys.push(observed_key(peer, account, value)); }
            }
        }
        let count = keys.len();
        assert_eq!((count, keys.into_iter().collect::<std::collections::BTreeSet<_>>().len()), (9 * 9 * 4, count));
        assert_eq!(paid_key("claude", "one"), r#"usage.paid.v1:["claude","one"]"#);
        assert_eq!(observed_key("claude", "one", "weekly"), r#"usage.observed.v1:["claude","one","weekly"]"#);
    }

    #[test]
    fn credits_are_saved_only_for_the_active_account_with_their_own_time() {
        let (_tmp, conn) = test_db();
        let save = |peer: &str, id: &str, r: &ParsedUsage| record_usage_snapshot(&conn, peer, id, r).unwrap();
        let spent = |spent: f64, hours: i64| PaidReading::Spending { spent, limit: 50.0, unit: "USD".into(), source: "usage_cmd".into(),
            observed_at: iso(hours).unwrap(), reset_at: None };
        let read = |paid: PaidReading, hours: i64| ParsedUsage { paid: Some(paid), ..weekly(40.0, Some(at(hours))) };

        // Claude: each account keeps its own credits, and the standby account's are never changed.
        save("claude", "one", &read(spent(6.0, 1), 1));
        save("claude", "two", &read(spent(9.0, 2), 2));
        assert_eq!((saved_paid(&conn, "claude", "one"), saved_paid(&conn, "claude", "two")), (Some(spent(6.0, 1)), None), "two is not active");
        conn.execute("UPDATE accounts SET is_active=(account_id='two') WHERE peer_id='claude'", []).unwrap();
        save("claude", "one", &read(spent(7.0, 3), 3));
        save("claude", "two", &read(spent(9.0, 3), 3));
        assert_eq!((saved_paid(&conn, "claude", "one"), saved_paid(&conn, "claude", "two")), (Some(spent(6.0, 1)), Some(spent(9.0, 3))));
        conn.execute("UPDATE accounts SET is_active=1 WHERE peer_id='claude'", []).unwrap();
        save("claude", "two", &read(spent(10.0, 4), 4));
        assert_eq!(saved_paid(&conn, "claude", "two"), Some(spent(9.0, 3)), "two active accounts: not clear whose it is");

        // A quota reading doesn't move the credits' time, and a credits reading doesn't move quota's.
        save("agy", "default", &read(agy_paid(500, "usage_cmd", 1), 1));
        save("agy", "default", &weekly(39.0, Some(at(9))));
        assert_eq!((saved_paid(&conn, "agy", "default"), times(&conn, "agy", "default")), (Some(agy_paid(500, "usage_cmd", 1)), [iso(9), None, None]));
        let others = |conn: &Connection| everything(conn).into_iter().filter(|row| !row.starts_with("usage.paid.v1:")).collect::<Vec<_>>();
        let before = others(&conn);
        record_footer_credits(&conn, "agy", "default", &agy_paid(0, "agy_footer", 12)).unwrap();
        assert_eq!((saved_paid(&conn, "agy", "default"), others(&conn)), (Some(agy_paid(0, "agy_footer", 12)), before), "a footer changes only the credits");
        record_footer_credits(&conn, "agy", "default", &agy_paid(700, "agy_footer", 11)).unwrap();
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(0, "agy_footer", 12)), "an older reading");

        // A damaged or older row is not a reading, and it doesn't stop the next one.
        let t = iso(99).unwrap();
        for row in ["{".to_string(), String::new(), "null".into(), "0".into(), "{}".into(), r#"{"balance":0}"#.into(), r#"{"balance":{"amount":0}}"#.into(),
            format!(r#"{{"amount":0,"unit":"AI Credits","source":"agy_footer","observed_at":"{t}"}}"#),
            format!(r#"{{"balance":{{"amount":-1,"unit":"AI Credits","source":"agy_footer","observed_at":"{t}"}}}}"#),
            format!(r#"{{"balance":{{"amount":null,"unit":"AI Credits","source":"agy_footer","observed_at":"{t}"}}}}"#),
            r#"{"balance":{"amount":0,"unit":"AI Credits","source":"agy_footer","observed_at":"soon"}}"#.into(),
            format!(r#"{{"spending":{{"spent":0,"unit":"USD","source":"usage_cmd","observed_at":"{t}","reset_at":null}}}}"#),
            format!(r#"{{"spending":{{"spent":-1,"limit":50,"unit":"USD","source":"usage_cmd","observed_at":"{t}","reset_at":null}}}}"#)] {
            set_meta(&conn, &paid_key("agy", "default"), &row).unwrap();
            assert_eq!(saved_paid(&conn, "agy", "default"), None, "{row}");
        }

        // A screen that names another account: its credits aren't saved. The quota is saved as before.
        let named = |label: &str, amount: u64, hours: i64| ParsedUsage { account_label: Some(label.into()), ..read(agy_paid(amount, "usage_cmd", hours), hours) };
        save("agy", "default", &named("person@example.com", 600, 13));
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(600, "usage_cmd", 13)));
        save("agy", "default", &ParsedUsage { weekly_remaining_pct: Some(12.0), ..named("other@example.com", 800, 14) });
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(600, "usage_cmd", 13)), "another name");
        assert_eq!(account(&conn, "agy", "default").weekly_remaining_pct, Some(12.0), "the quota is saved as before");
        conn.execute("INSERT INTO accounts(peer_id,account_id,is_active) VALUES('agy','spare',0)", []).unwrap();
        record_footer_credits(&conn, "agy", "default", &agy_paid(900, "agy_footer", 15)).unwrap();
        save("agy", "default", &named("spare@example.com", 900, 15));
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(600, "usage_cmd", 13)), "two accounts: unverified footer refused, and the name must match");
        save("agy", "default", &named("Default@example.com", 1000, 16));
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(1000, "usage_cmd", 16)));
        // Multi-account footer succeeds once caller supplies a verified matching account label (e.g. from /proc/<pid>/environ).
        assert!(!record_paid_reading(&conn, "agy", "default", &agy_paid(1100, "agy_footer", 17), Some("spare")).unwrap());
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(1000, "usage_cmd", 16)));
        assert!(record_paid_reading(&conn, "agy", "default", &agy_paid(1100, "agy_footer", 17), Some("default")).unwrap());
        assert_eq!(saved_paid(&conn, "agy", "default"), Some(agy_paid(1100, "agy_footer", 17)));
    }

    #[test]
    fn usage_read_accepts_live_80x50_agy_truncated_helpers_and_turn_running() {
        let live = concat!(
            "  ○ Thought for 46.3s (ctrl+o to expand)\n",
            "  ● Ran 12 commands (+1 · python3 - <<'PY' imp... ×9 · ls - ... (ctrl+o to expand)\n",
            "  ● Spawned 1 subagent\n",
            "  ● Running (cd /home/tj/Developer/cuteafd/peerswarm.sta...\n",
            "  ▸ Thought for 12s, 290 tokens\n",
            "\n",
            "  Re-armed reactive wait task-11212 (peerswarm wait --peer agy --timeout 600 --merges).\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            ">\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  ● [20:59:18] cd /home/tj/Developer/cuteafd/peerswarm.state/peers/ag... running\n",
            "  ● Agent(research: Review #518 ERNIE #26 Spark FP32 Code Au...)  Tar... · 2m30s\n",
            "  ● Agent(self: Item #69 Hy4-flash 48-Program Audit & 2x...)  Genera... · 25m17s\n",
            "  ● Agent(self: Item #69 Kimi 161-Program Coverage & Bat...)  Gene... · 2h19m10s\n",
            "  ● Agent(self: Item #69 Hy4 Integer MLA KV Phase 2 GPU ...)  Target ... · 2h40m22s\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "? for shortcuts          Gemini 4 Neon · high · 4 subagent(s) · AI Credits: 8,813\n",
        );
        assert!(tmux::usage_read_screen("agy", live).is_some(), "live 80x50 agy screen must be readable");
        assert!(usage_read_status_ok("agy", "waiting", live));
        assert!(usage_read_status_ok("agy", "busy", live));
        assert_eq!(
            agy_footer_credits(live, at(5)),
            Some(agy_paid(8813, "agy_footer", 5))
        );
        // Narrow 80-col footer omitting `? for shortcuts` AND overflow `↓ 2 more` below `●` rows.
        let narrow_with_more = live
            .replace(
                "  ● Agent(self: Item #69 Hy4 Integer MLA KV Phase 2 GPU ...)  Target ... · 2h40m22s\n",
                "  ● Agent(self: Item #69 Hy4 Integer MLA KV Phase 2 GPU ...)  Target ... · 2h40m22s\n  ↓ 2 more\n",
            )
            .replace(
                "? for shortcuts          Gemini 4 Neon · high · 4 subagent(s) · AI Credits: 8,813",
                "  Gemini 4 Neon · xhigh · 1 task(s) · /tasks · AI Credits: 8813",
            );
        assert_eq!(
            agy_footer_credits(&narrow_with_more, at(6)),
            Some(agy_paid(8813, "agy_footer", 6))
        );

        // Active work, drafts, spinners, and asking helper rows must still fail closed.
        for (why, refused) in [
            ("active footer", live.replace("? for shortcuts", "esc to cancel  ")),
            ("draft", live.replace("\n>\n", "\n> draft text\n")),
            ("spinner", live.replace("  Re-armed reactive", "  ⣯ Running command... 2s\n  Re-armed reactive")),
            ("helper asking approval", live.replace("Tar... · 2m30s", "Waiting for approval · 2m30s")),
            ("helper needs input", live.replace("Genera... · 25m17s", "Needs your input · 25m17s")),
        ] {
            assert!(tmux::usage_read_screen("agy", &refused).is_none(), "must refuse: {why}");
        }
    }

    #[test]
    fn claude_spending_handles_narrow_layout_and_same_year_reset() {
        let narrow = "   Settings  Status   Config   Usage   Stats\n   Current week (all models)\n   ██ 80% used\n   Usage credits · $12.50 / $50 spent · Resets Dec 1 (Asia/Taipei)\n   █████\n   25% used\n";
        let now = Utc.with_ymd_and_hms(2026, 11, 15, 4, 0, 0).unwrap();
        let paid = claude_spending(narrow, now).expect("narrow claude spending");
        assert_eq!(
            paid,
            PaidReading::Spending {
                spent: 12.5,
                limit: 50.0,
                unit: "USD".into(),
                source: "usage_cmd".into(),
                observed_at: observed_iso(now),
                reset_at: Some("2026-11-30T16:00:00Z".into()),
            }
        );
    }

    #[test]
    fn claude_cached_usage_parses_quota_and_credits_with_account_isolation() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 13, 0, 0).unwrap();
        let fetched_ms = (now - ChronoDuration::seconds(90)).timestamp_millis();
        let raw = serde_json::json!({
            "projects": { "/home/tj/Developer/cuteafd": {} },
            "oauthAccount": {
                "accountUuid": "acct-uuid-1",
                "emailAddress": "tj@vimoin.com"
            },
            "cachedUsageUtilization": {
                "fetchedAtMs": fetched_ms,
                "accountUuid": "acct-uuid-1",
                "utilization": {
                    "five_hour": null,
                    "seven_day": { "utilization": 82, "resets_at": "2026-12-05T15:00:00.876734+00:00" },
                    "limits": [
                        { "kind": "weekly_all", "percent": 82, "resets_at": "2026-12-05T15:00:00.876734+00:00" },
                        { "kind": "weekly_scoped", "percent": 33, "scope": { "model": { "display_name": "Fable" } } }
                    ],
                    "extra_usage": {
                        "is_enabled": true,
                        "monthly_limit": 5000,
                        "used_credits": 250,
                        "currency": "USD",
                        "decimal_places": 2
                    }
                }
            }
        })
        .to_string();
        let roots = vec!["/home/tj/Developer/cuteafd".to_string()];
        let parsed = parse_claude_cached_usage_json(&raw, "vimoin", false, &roots, now).expect("vimoin parsed");
        assert_eq!(parsed.weekly_remaining_pct, Some(18.0));
        assert_eq!(parsed.secondary_pool_remaining_pct, Some(67.0));
        assert_eq!(parsed.source, "claude_cache");
        assert!(matches!(
            parsed.paid,
            Some(PaidReading::Spending { spent, limit, ref source, .. })
                if (spent - 2.5).abs() < 1e-6 && (limit - 50.0).abs() < 1e-6 && source == "claude_cache"
        ));
        // Wrong account in multi-account pool, wrong workspace, UUID mismatch, and stale cache all reject.
        assert!(parse_claude_cached_usage_json(&raw, "tpurtell", false, &roots, now).is_none());
        assert!(parse_claude_cached_usage_json(&raw, "vimoin", false, &["/tmp/other-ws".into()], now).is_none());
        assert!(parse_claude_cached_usage_json(&raw.replace("\"acct-uuid-1\"", "\"acct-uuid-2\""), "vimoin", false, &roots, now).is_some()); // both replaced -> ok
        let mismatch = raw.replacen("acct-uuid-1", "acct-uuid-other", 1);
        assert!(parse_claude_cached_usage_json(&mismatch, "vimoin", false, &roots, now).is_none());
        assert!(parse_claude_cached_usage_json(&raw, "vimoin", false, &roots, now + ChronoDuration::hours(25)).is_none());
    }

    #[test]
    fn codex_v174_session_status_modal_parses_wrapped_reset_and_guards_overlay() {
        let now = Utc.with_ymd_and_hms(2026, 12, 4, 5, 45, 0).unwrap();
        let before = concat!(
            "› Subagent(s) completed while idle: qwen4_reference_cpu.\n\n",
            "• Completed `/root/qwen4_design_cpu`\n\n",
            "› Ask Codex to do anything\n",
            "  GPT-6.2-Sol high · ~/example · Context 39% left · weekly 88% left\n",
        );
        let modal = concat!(
            "› Subagent(s) completed while idle: qwen4_reference_cpu.\n",
            "• Completed `/root/qwen4_design_cpu`\n\n",
            "  >_ Session status                                                   v0.174.0\n\n",
            "   Overview   Configuration   Session\n\n",
            "  Model:               GPT-6.2-Sol (reasoning high, summaries auto)\n",
            "  Context window:      [████████░░░░░░░░░░░░] 39% left (296K used / 475K)\n",
            "  Weekly limit:        [██████████████████░░] 88% left\n",
            "                       (resets 4:00 PM on 10 Dec)\n",
            "  Credits:             56777 credits\n\n",
            "  ←/→ tabs · ↑/↓/j/k select · c copy all · u usage settings · esc close\n",
        );
        assert!(usage_overlay("codex", modal));
        assert!(!usage_overlay("codex", before));
        assert!(codex_session_status_modal(modal).is_some());

        let parsed = new_usage_reading("codex", before, modal, now).expect("modal reading");
        assert_eq!(parsed.source, "usage_cmd");
        assert_eq!(parsed.weekly_remaining_pct, Some(88.0));
        assert_eq!(parsed.credits_balance, Some(56777.0));
        assert!(parsed.weekly_resets_at.is_some(), "wrapped reset line must parse: {parsed:?}");
        assert_eq!(parsed.observed_at, None);

        // Already-open modal in `before` or stale-limits warning must return None.
        assert!(new_usage_reading("codex", modal, modal, now).is_none());
        let stale = modal.replace("  Credits:             56777 credits", "  Warning: limits may be\n  stale - run /status again");
        assert!(usage_overlay("codex", &stale));
        assert!(new_usage_reading("codex", before, &stale, now).is_none());

        // Wrapped reset regex must never steal a reset timestamp from a following limit line.
        let no_weekly_reset = "  Weekly limit: [██████████] 88% left\n  5h limit: [█████░░░░░] 50% left (resets 4:00 PM on 10 Dec)\n";
        let split = parse_codex_usage(no_weekly_reset, now).expect("split limits");
        assert_eq!(split.weekly_remaining_pct, Some(88.0));
        assert_eq!(split.weekly_resets_at, None);
        assert_eq!(split.five_hour_remaining_pct, Some(50.0));
        assert!(split.five_hour_resets_at.is_some());

        // Overlay must reject closed prompt, active work, approval modal, status footer, and legacy inline card.
        for (why, bad) in [
            ("restored placeholder prompt", format!("{modal}\n› Ask Codex to do anything\n")),
            ("restored empty prompt", format!("{modal}\n› \n")),
            ("working footer below modal", format!("{modal}\n  ← for agents · esc to interrupt\n")),
            ("status footer below modal", format!("{modal}\n  GPT-6.2-Sol high · Context 39% left · weekly 88% left\n")),
            ("approval modal", format!("{modal}\nPermission required: press enter to confirm\n")),
            ("legacy inline card", "› /status\n  >_ OpenAI Codex (v0.172.0)\n  Weekly limit: [████████░░] 88% left\n› Ask Codex to do anything\n".to_string()),
        ] {
            assert!(!usage_overlay("codex", &bad), "must reject: {why}");
        }
    }

    #[test]
    fn peer_usage_probe_due_tracks_observation_age_and_pending_refresh() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let t0 = Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap();

        // Undated account ("age not known") is immediately due.
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0));
        assert!(peer_usage_probe_due(&ws, &conn, "codex", t0));

        // After a fresh dated reading, not due until interval elapses.
        record_usage_snapshot_at(&conn, "claude", "default", &weekly(50.0, Some(t0)), observed_iso(t0)).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(60)));
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(usage_probe_interval_secs(&ws) as i64 + 1)));

        // Codex `jsonl` and `/status` (`usage_cmd`) intentionally leave `observed_at = None`;
        // a fresh reading must NOT immediately re-trigger `/status` on the next collector tick.
        for src in ["jsonl", "usage_cmd"] {
            let reading = ParsedUsage {
                weekly_remaining_pct: Some(88.0),
                source: src.to_string(),
                observed_at: None,
                ..Default::default()
            };
            record_usage_snapshot_at(&conn, "codex", "default", &reading, observed_iso(t0)).unwrap();
            assert!(!peer_usage_probe_due(&ws, &conn, "codex", t0 + ChronoDuration::seconds(60)), "fresh codex {src}");
            assert!(peer_usage_probe_due(&ws, &conn, "codex", t0 + ChronoDuration::seconds(usage_probe_interval_secs(&ws) as i64 + 1)), "stale codex {src}");
        }

        // Queuing a pending refresh makes even a fresh peer immediately due until cleared.
        queue_pending_usage_refresh(&conn, "claude").unwrap();
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(60)));
        clear_pending_usage_refresh(&conn, "claude").unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(60)));

        queue_pending_usage_refresh(&conn, "codex").unwrap();
        assert!(peer_usage_probe_due(&ws, &conn, "codex", t0 + ChronoDuration::seconds(60)));
        clear_pending_usage_refresh(&conn, "codex").unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "codex", t0 + ChronoDuration::seconds(60)));
    }

    #[test]
    fn peer_usage_probe_due_accelerates_near_empty_and_unconfirmed_quota_exhausted() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-xhigh\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();

        // Default failover cutoff is now 0.5% (effective 0%).
        assert!((ws.config.budget.failover_below_pct - 0.5).abs() < 1e-6);

        // 1. Healthy quota (10%) stays on normal 30m cadence.
        record_usage_snapshot_at(&conn, "claude", "default", &weekly(10.0, Some(t0)), observed_iso(t0)).unwrap();
        conn.execute("UPDATE peers SET status = 'idle' WHERE id = 'claude'", []).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(360)));

        // 2. Near-empty quota (1.5% in (0.5, 2.0]) tightens cadence to 5m (300s).
        record_usage_snapshot_at(&conn, "claude", "default", &weekly(1.5, Some(t0)), observed_iso(t0)).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(240)));
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(301)));

        // 3. Pane hits `quota_exhausted` while numerical reading is still > 0.5% -> 2m (120s) fast re-probe!
        conn.execute("UPDATE peers SET status = 'quota_exhausted' WHERE id = 'claude'", []).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(60)));
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(121)));

        // 4. Once numerical reading confirms <= 0.5% (0.0%), even if status stays `quota_exhausted`
        //    (e.g. no standby available), stop fast-probing and revert to normal 30m cadence!
        record_usage_snapshot_at(&conn, "claude", "default", &weekly(0.0, Some(t0)), observed_iso(t0)).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(600)));
        assert!(peer_usage_probe_due(&ws, &conn, "claude", t0 + ChronoDuration::seconds(usage_probe_interval_secs(&ws) as i64 + 1)));

        // 5. Same fast cadence bypasses agy's 15m `AGY_CHECK_SECS` cooldown so zero-keystroke
        //    `agy usage --json` confirms exhaustion within 2m / drains last 2% at 5m cadence.
        record_usage_snapshot_at(&conn, "agy", "default", &weekly(1.2, Some(t0)), observed_iso(t0)).unwrap();
        set_meta(&conn, &agy_check_key("agy"), &observed_iso(t0)).unwrap();
        conn.execute("UPDATE peers SET status = 'idle' WHERE id = 'agy'", []).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "agy", t0 + ChronoDuration::seconds(240)));
        assert!(peer_usage_probe_due(&ws, &conn, "agy", t0 + ChronoDuration::seconds(301)));

        conn.execute("UPDATE peers SET status = 'quota_exhausted' WHERE id = 'agy'", []).unwrap();
        assert!(!peer_usage_probe_due(&ws, &conn, "agy", t0 + ChronoDuration::seconds(60)));
        assert!(peer_usage_probe_due(&ws, &conn, "agy", t0 + ChronoDuration::seconds(121)));
    }

    #[test]
    fn agy_coordinator_discovery_resolves_live_root_and_excludes_personal_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n";
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(repo.clone()).unwrap();
        let peer_main = ws.peers_dir.join("agy").join("main");
        std::fs::create_dir_all(&peer_main).unwrap();

        let make_tr = |cid: &str, body: &str| {
            let p = agy_transcript_path(&home, cid);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(&p, body).unwrap();
            p
        };
        let repo_str = ws.repo_root.display().to_string();
        let root_tr = make_tr("root-live-uuid", &format!("{{\"content\":\"{repo_str}\"}}\n"));
        let sub_tr = make_tr("sub-child-uuid", &format!("{{\"content\":\"{repo_str}\"}}\n"));
        let _personal_tr = make_tr("personal-uuid", &format!("{{\"content\":\"{repo_str}\"}}\n"));

        // Write last_conversations.json pointing peers/agy/main -> root-live-uuid.
        let lc = home.join(".gemini/antigravity-cli/cache/last_conversations.json");
        std::fs::create_dir_all(lc.parent().unwrap()).unwrap();
        std::fs::write(&lc, serde_json::json!({ peer_main.display().to_string(): "root-live-uuid" }).to_string()).unwrap();

        // Write conversation_summaries.db with root, child, and unrelated personal session.
        let cdb_path = home.join(".gemini/antigravity-cli/conversation_summaries.db");
        let cdb = Connection::open(&cdb_path).unwrap();
        cdb.execute_batch(
            "CREATE TABLE conversation_summaries (
                conversation_id TEXT PRIMARY KEY,
                parent_conversation_id TEXT,
                nesting_depth INTEGER,
                workspace_uris TEXT
            );
            INSERT INTO conversation_summaries VALUES ('root-live-uuid', '', 0, '[]');
            INSERT INTO conversation_summaries VALUES ('sub-child-uuid', 'root-live-uuid', 1, '[]');
            INSERT INTO conversation_summaries VALUES ('personal-uuid', '', 0, '[]');",
        )
        .unwrap();

        // Even with a stale DB session_id pointing to a nonexistent folder, live root is main!
        let found = discover_agy_coordinator_jsonl_files(&home, &ws, "agy", &repo_str, Some("stale-missing-uuid"));
        assert_eq!(found.len(), 2, "got {found:?}");
        assert!(found.contains(&(root_tr, false)), "live root must be main (is_sub=false)");
        assert!(found.contains(&(sub_tr, true)), "descendant must be subagent (is_sub=true)");
    }

    fn mk_acct(
        peer_id: &str,
        account_id: &str,
        plan_usd: f64,
        is_active: bool,
        weekly: Option<f64>,
        weekly_resets_at: Option<String>,
        five_hour: Option<f64>,
        five_hour_resets_at: Option<String>,
    ) -> AccountRecord {
        AccountRecord {
            peer_id: peer_id.to_string(),
            account_id: account_id.to_string(),
            plan_usd,
            is_active,
            five_hour_remaining_pct: five_hour,
            five_hour_resets_at,
            weekly_remaining_pct: weekly,
            weekly_resets_at,
            secondary_pool_remaining_pct: None,
            credits_balance: None,
            exhausted: false,
            exhausted_at: None,
            last_checked_at: None,
            last_switched_at: None,
            source: Some("usage_cmd".to_string()),
            raw_note: None,
        }
    }

    #[test]
    fn edf_single_account_near_reset_stays_full_and_not_throttled() {
        // Codex at 18% remaining with 5.1h left, burning 0.5%/hr -> projects 15.5% (>= 5% reserve) -> FULL!
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 14, 30, 0).unwrap();
        let reset = (now + ChronoDuration::minutes(306)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("codex", "default", 500.0, true, Some(18.0), Some(reset), Some(90.0), None);
        let emp = EmpiricalRate {
            tokens_per_pct: 100_000_000.0,
            usd_per_pct: 12.0,
            net_pct_drop: 12.0,
            sample_hours: 24.0,
        };
        // 0.5%/hr = 50M tok/hr ($6/hr) -> 25M / 30m ($3), 150M / 3h ($18), 1200M / 24h ($144)
        let dec = evaluate_pool_pacing_and_throttle(
            &[acc.clone()],
            Some(&acc),
            Some(18.0),
            false,
            &[],
            false,
            Some(&emp),
            25_000_000,
            150_000_000,
            1_200_000_000,
            3.0,
            18.0,
            144.0,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert_eq!(dec.routing_status, "FULL", "18% with 5.1h left must NOT be throttled: {:?}", dec);
        assert!((dec.routing_weight - 1.0).abs() < 1e-6);
        assert_eq!(dec.pacing.throttle_mode, "none");
        assert!(dec.pacing.projected_min_remaining_pct.unwrap() > 14.5);
        assert!(dec.pacing.projected_excess_above_reserve_pct.unwrap() > 9.5);
        assert!(dec.pacing.projected_waste_at_next_reset_pct.unwrap() > 9.5);
    }

    #[test]
    fn edf_hard_floor_triggers_conserve_at_5_pct() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 14, 30, 0).unwrap();
        let reset = (now + ChronoDuration::hours(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("codex", "default", 500.0, true, Some(4.5), Some(reset.clone()), Some(80.0), None);
        let dec = evaluate_pool_pacing_and_throttle(
            &[acc.clone()],
            Some(&acc),
            Some(4.5),
            false,
            &[],
            false,
            None,
            0,
            0,
            0,
            0.0,
            0.0,
            0.0,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert_eq!(dec.routing_status, "CONSERVE");
        assert!((dec.routing_weight - 0.25).abs() < 1e-6);
        assert_eq!(dec.pacing.throttle_mode, "hard_floor");

        // When a healthy standby account exists above floor, do NOT hard-floor at 4.5%.
        let standby = mk_acct("claude", "vimoin", 200.0, false, Some(65.0), Some(reset), Some(100.0), None);
        let dec_pool = evaluate_pool_pacing_and_throttle(
            &[acc.clone(), standby.clone()],
            Some(&acc),
            Some(4.5),
            false,
            &[&standby],
            true,
            None,
            0,
            0,
            0,
            0.0,
            0.0,
            0.0,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert_ne!(dec_pool.pacing.throttle_mode, "hard_floor");
        assert_eq!(dec_pool.routing_status, "FULL");
    }

    #[test]
    fn edf_predictive_throttle_scales_smoothly_with_confidence() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 14, 30, 0).unwrap();
        let reset = (now + ChronoDuration::hours(159)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("agy", "default", 200.0, true, Some(89.7), Some(reset), Some(95.0), None);

        // Same 1.5%/hr burn, low vs high calibration confidence.
        let low_emp = EmpiricalRate {
            tokens_per_pct: 100_000_000.0,
            usd_per_pct: 20.0,
            net_pct_drop: 3.0,
            sample_hours: 4.0,
        };
        let high_emp = EmpiricalRate {
            tokens_per_pct: 100_000_000.0,
            usd_per_pct: 20.0,
            net_pct_drop: 10.0,
            sample_hours: 14.0,
        };
        let dec_low = evaluate_pool_pacing_and_throttle(
            &[acc.clone()],
            Some(&acc),
            Some(89.7),
            false,
            &[],
            false,
            Some(&low_emp),
            75_000_000,
            450_000_000,
            3_600_000_000,
            15.0,
            90.0,
            720.0,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        let dec_high = evaluate_pool_pacing_and_throttle(
            &[acc.clone()],
            Some(&acc),
            Some(89.7),
            false,
            &[],
            false,
            Some(&high_emp),
            75_000_000,
            450_000_000,
            3_600_000_000,
            15.0,
            90.0,
            720.0,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert!(dec_high.pacing.confidence > dec_low.pacing.confidence);
        assert_eq!(dec_high.routing_status, "MODERATE");
        assert_eq!(dec_high.pacing.throttle_mode, "predictive");
        assert!(
            dec_high.routing_weight < dec_low.routing_weight,
            "higher confidence should throttle more firmly: high={} low={}",
            dec_high.routing_weight,
            dec_low.routing_weight
        );
        assert!(dec_high.routing_weight > 0.35 && dec_high.routing_weight < 0.85);
    }

    #[test]
    fn edf_multi_account_staggered_resets_slightly_and_widely_spaced() {
        // Case A: Slightly staggered Claude pool (tpurtell 2% / 83.4h, vimoin 14% / 96.4h)
        let claude_pool = vec![
            PoolAccountInput { weight: 1.0, remaining_pct: 2.0, reset_hours: Some(83.4) },
            PoolAccountInput { weight: 1.0, remaining_pct: 14.0, reset_hours: Some(96.4) },
        ];
        let r_safe_claude = compute_edf_sustainable_rate(&claude_pool, 5.0).unwrap();
        // tpurtell (2%) is already below the 5% reserve floor (0% usable); vimoin has 14% - 5% = 9% usable across 83.4h -> ~0.108%/hr!
        assert!(
            (r_safe_claude - (9.0 / 83.4)).abs() < 0.01,
            "expected ~0.108%/hr, got {r_safe_claude}"
        );
        let (margin_burn, _waste) = simulate_edf_pool(&claude_pool, 2.2, 5.0);
        assert!(margin_burn < -5.0, "burning 2.2%/hr with 16% over 83.4h must project severe deficit");

        // Case B: Significantly staggered future 2x Google pool (acct1 60% / 48h, acct2 80% / 132h)
        let google_pool = vec![
            PoolAccountInput { weight: 1.0, remaining_pct: 60.0, reset_hours: Some(48.0) },
            PoolAccountInput { weight: 1.0, remaining_pct: 80.0, reset_hours: Some(132.0) },
        ];
        let r_clear = compute_edf_clearing_rate(&google_pool, 5.0).unwrap();
        // Clearing acct1 (60% -> 5% in 48h) requires 55 / 48 = 1.1458 %/hr!
        assert!((r_clear - (55.0 / 48.0)).abs() < 0.02, "expected ~1.146%/hr, got {r_clear}");
        let r_safe_google = compute_edf_sustainable_rate(&google_pool, 5.0).unwrap();
        assert!(
            r_safe_google >= r_clear,
            "2-account pool sustainable rate ({r_safe_google}) must support clearing acct1 ({r_clear})"
        );
        // At clearing rate, EDF finishes acct1 cleanly at 5% with zero waste and >=5% margin across 132h!
        let (margin_clear, waste_clear) = simulate_edf_pool(&google_pool, r_clear, 5.0);
        assert!(margin_clear >= -0.1, "clearing rate must remain >= 5% reserve: margin={margin_clear}");
        assert!(waste_clear < 0.5, "clearing rate should leave ~0 waste at 48h: waste={waste_clear}");
        // At slow burn 0.40%/hr, EDF projects large expiring waste at acct1's 48h reset!
        let (margin_slow, waste_slow) = simulate_edf_pool(&google_pool, 0.40, 5.0);
        assert!(margin_slow > 20.0);
        assert!((waste_slow - (60.0 - 0.40 * 48.0 - 5.0)).abs() < 0.5, "got waste={waste_slow}");
    }

    #[test]
    fn pace_multiplier_slider_converges_to_target_reserve_at_reset() {
        let reserve = 5.0;
        for m in [0.5_f64, 1.0, 1.5, 2.0] {
            let at_start = reserve + (100.0 - reserve) * 1.0_f64.powf(m);
            let at_reset = reserve + (100.0 - reserve) * 0.0_f64.powf(m);
            assert!((at_start - 100.0).abs() < 1e-6);
            assert!((at_reset - reserve).abs() < 1e-6, "m={m} must land at 5% reserve at reset");
        }
        // Higher pace_multiplier targets lower remaining mid-week (burn faster early, still end at 5%).
        let mid_normal = reserve + (100.0 - reserve) * 0.5_f64.powf(1.0);
        let mid_fast = reserve + (100.0 - reserve) * 0.5_f64.powf(1.5);
        assert!(mid_fast < mid_normal, "fast slider ({mid_fast}) should burn faster mid-week than 1.0 ({mid_normal})");

        let now = Utc.with_ymd_and_hms(2026, 12, 1, 14, 30, 0).unwrap();
        let reset = (now + ChronoDuration::hours(84)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("agy", "default", 200.0, true, Some(80.0), Some(reset), Some(95.0), None);
        let dec_1 = evaluate_pool_pacing_and_throttle(
            &[acc.clone()], Some(&acc), Some(80.0), false, &[], false, None, 0, 0, 0, 0.0, 0.0, 0.0, 5.0, 5.0, 15.0, 3.0, 1.0, now,
        );
        let dec_fast = evaluate_pool_pacing_and_throttle(
            &[acc.clone()], Some(&acc), Some(80.0), false, &[], false, None, 0, 0, 0, 0.0, 0.0, 0.0, 5.0, 5.0, 15.0, 3.0, 1.5, now,
        );
        assert!(
            dec_fast.pacing.target_rate_pct_per_hr.unwrap() > dec_1.pacing.target_rate_pct_per_hr.unwrap(),
            "pace_multiplier=1.5 should raise target_rate"
        );
    }

    #[test]
    fn effective_remaining_preserves_weekly_when_five_hour_expired_issue_152() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 14, 30, 0).unwrap();
        let future_w = (now + ChronoDuration::hours(100)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let past_5h = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("agy", "default", 200.0, true, Some(85.0), Some(future_w), Some(0.0), Some(past_5h));
        assert_eq!(effective_remaining(&acc, now), Some(85.0));
        assert!(!weekly_past_reset(&acc, now));
        assert!(five_hour_past_reset(&acc, now));
    }

    #[test]
    fn standby_probe_persists_observation_and_paid_for_inactive_account() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n[[peers.claude.accounts]]\nid = \"tpurtell\"\nplan_usd = 200\n[[peers.claude.accounts]]\nid = \"vimoin\"\nplan_usd = 200\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        // Make vimoin active, tpurtell standby.
        conn.execute("UPDATE accounts SET is_active = CASE WHEN account_id='vimoin' THEN 1 ELSE 0 END WHERE peer_id='claude'", []).unwrap();

        let t0 = Utc.with_ymd_and_hms(2026, 12, 1, 14, 0, 0).unwrap();
        let reset = (t0 + ChronoDuration::hours(80)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut reading = ParsedUsage {
            weekly_remaining_pct: Some(2.0),
            weekly_resets_at: Some(reset.clone()),
            secondary_pool_remaining_pct: Some(9.0),
            account_label: Some("tpurtell@gmail.com".to_string()),
            paid: Some(PaidReading::Spending {
                spent: 0.0,
                limit: 50.0,
                unit: "USD".into(),
                source: "claude_cache".into(),
                observed_at: observed_iso(t0),
                reset_at: Some("2027-01-01".into()),
            }),
            source: "claude_cache".into(),
            observed_at: Some(t0),
            ..Default::default()
        };
        tag_standby_source(&mut reading, t0);
        assert_eq!(reading.source, "standby_probe");
        record_usage_snapshot_at(&conn, "claude", "tpurtell", &reading, observed_iso(t0)).unwrap();
        set_meta(&conn, &standby_probe_key("claude", "tpurtell"), &observed_iso(t0)).unwrap();

        // Standby row + observed_at + paid persisted; active vimoin untouched.
        let tp = account(&conn, "claude", "tpurtell");
        assert_eq!(tp.weekly_remaining_pct, Some(2.0));
        assert_eq!(tp.source.as_deref(), Some("standby_probe"));
        assert!(observed_time(&conn, &observed_key("claude", "tpurtell", "weekly"), tp.weekly_remaining_pct).is_some());
        assert!(saved_paid(&conn, "claude", "tpurtell").is_some());
        assert_eq!(account(&conn, "claude", "vimoin").weekly_remaining_pct, None);

        // Due checks: active account never due; freshly probed standby not due; overdue or post-reset standby due.
        assert!(!standby_account_due(&ws, &conn, "claude", "vimoin", t0 + ChronoDuration::hours(10)));
        assert!(!standby_account_due(&ws, &conn, "claude", "tpurtell", t0 + ChronoDuration::hours(2)));
        assert!(standby_account_due(&ws, &conn, "claude", "tpurtell", t0 + ChronoDuration::hours(7)));
        assert!(standby_account_due(&ws, &conn, "claude", "tpurtell", t0 + ChronoDuration::hours(81)));
    }

    #[test]
    fn predictive_moderate_above_25_pct_does_not_flap_notices() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let reset = (now + ChronoDuration::hours(150)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        // Baseline healthy observation at 95%
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 95.0, five_hour_remaining_pct = 95.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'default'",
            params![reset, now_iso()],
        ).unwrap();
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty());

        // 1. Narrow-band predictive MODERATE (86% remaining, weight ~0.80 > 0.65):
        //    must stay quiet (budget_state = healthy, ZERO notices even after 2h!).
        let t_old = (now - ChronoDuration::hours(14)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_now = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, weekly_resets_at, source, created_at) VALUES ('agy', 'default', 94.0, 90.0, ?1, 'usage_cmd', ?2)",
            params![reset, t_old],
        ).unwrap();
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, weekly_resets_at, source, created_at) VALUES ('agy', 'default', 86.0, 90.0, ?1, 'usage_cmd', ?2)",
            params![reset, t_now],
        ).unwrap();
        // ~1.0%/hr mild over-burn vs 0.54%/hr target -> gentle weight ~0.70..0.85 (> 0.65)
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at) VALUES ('agy', 'default', 'gemini-4-neon-high', 's0', 0, 50000000, 0, 0, 0, 0, ?1), ('agy', 'default', 'gemini-4-neon-high', 's0', 0, 7000000, 0, 0, 0, 0, ?2)",
            params![(now - ChronoDuration::hours(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true), (now - ChronoDuration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)],
        ).unwrap();
        conn.execute("UPDATE accounts SET weekly_remaining_pct = 86.0 WHERE peer_id = 'agy' AND account_id = 'default'", []).unwrap();
        let rep_mild = compute_budget_report(&ws, &conn).unwrap();
        let agy_mild = rep_mild.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(agy_mild.routing_status, "MODERATE", "expected gentle predictive MODERATE: {:?}", agy_mild);
        assert!(agy_mild.routing_weight > PREDICTIVE_MATERIAL_WEIGHT_MAX, "expected gentle weight > 0.65: {:?}", agy_mild);
        assert_eq!(agy_mild.accounts[0].budget_state, "healthy", "narrow-band pacing must not highlight card as warning");
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty());
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::hours(2)).unwrap().is_empty());

        // 2. Heavy predictive over-burn (70% remaining, weight <= 0.65):
        //    must wait >= 30m sustained before firing ONCE, update in-place without stacking,
        //    auto-dismiss on override/recovery, and respect 2h cooldown against overnight flapping.
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, weekly_resets_at, source, created_at) VALUES ('agy', 'default', 70.0, 90.0, ?1, 'usage_cmd', ?2)",
            params![reset, t_now],
        ).unwrap();
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at) VALUES ('agy', 'default', 'gemini-4-neon-high', 's1', 0, 100000000, 1000000000, 0, 100000000, 0, ?1)",
            params![(now - ChronoDuration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)],
        ).unwrap();
        conn.execute("UPDATE accounts SET weekly_remaining_pct = 70.0 WHERE peer_id = 'agy' AND account_id = 'default'", []).unwrap();

        let rep = compute_budget_report(&ws, &conn).unwrap();
        let agy = rep.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(agy.routing_status, "MODERATE", "expected heavy predictive MODERATE at 70%: {:?}", agy);
        assert!(agy.routing_weight <= PREDICTIVE_MATERIAL_WEIGHT_MAX, "expected heavy weight <= 0.65: {:?}", agy);
        assert_eq!(agy.accounts[0].budget_state, "throttled");

        // At t=0 and t=+15m: sustain timer not met -> 0 notices!
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty());
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(15)).unwrap().is_empty());

        // At t=+31m: sustained heavy over-burn -> emits EXACTLY 1 notice!
        let n1 = evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(31)).unwrap();
        assert_eq!(n1.len(), 1);
        assert_eq!(n1[0].transition, "throttled");

        // Still heavy at 68% -> updates existing unread notice in-place (0 new notices, 1 unread row!)
        conn.execute("UPDATE accounts SET weekly_remaining_pct = 68.0 WHERE peer_id = 'agy' AND account_id = 'default'", []).unwrap();
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(35)).unwrap().is_empty());
        let (unread_cnt, latest_body): (i64, String) = conn.query_row(
            "SELECT COUNT(*), MAX(body) FROM operator_notices WHERE peer_id='agy' AND transition='throttled' AND read_at IS NULL",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(unread_cnt, 1, "must never stack unread throttling notices");
        assert!(latest_body.contains("68.0%"), "in-place refresh should show latest %: {latest_body}");

        // Enabling Ignore Throttle auto-dismisses the unread notice immediately!
        set_throttle_override(&ws, &conn, "agy", true, Some("test")).unwrap();
        let unread_after_ov: i64 = conn.query_row(
            "SELECT COUNT(*) FROM operator_notices WHERE peer_id='agy' AND transition='throttled' AND read_at IS NULL",
            [],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(unread_after_ov, 0, "throttle override must auto-dismiss unread throttling notices");

        // Restoring override during 2h cooldown must NOT immediately spam another predictive alert.
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(36)).unwrap().is_empty());
        set_throttle_override(&ws, &conn, "agy", false, None).unwrap();
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(40)).unwrap().is_empty());
    }

    #[test]
    fn multi_account_standby_suppresses_low_quota_flicker_and_reports_standby_accurately() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[[peers.agy.accounts]]
id = "tpurtell"
plan_usd = 200

[[peers.agy.accounts]]
id = "birdwhiz"
plan_usd = 200
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let t_now = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_old = (now - ChronoDuration::hours(14)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_bw = (now + ChronoDuration::hours(102)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_tp = (now + ChronoDuration::hours(166)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Active `birdwhiz` healthy baseline, standby `tpurtell` at 100%.
        conn.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = 'birdwhiz' THEN 1 ELSE 0 END WHERE peer_id = 'agy'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 50.0, five_hour_remaining_pct = 95.0, weekly_resets_at = ?1, last_checked_at = ?2, source = 'usage_cmd' WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![reset_bw, t_now],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 100.0, five_hour_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2, source = 'standby_probe' WHERE peer_id = 'agy' AND account_id = 'tpurtell'",
            params![reset_tp, t_now],
        )
        .unwrap();
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty());

        // 1. Reproduce live scenario: `birdwhiz` drops to 9.8% (<= 20%) while `tpurtell` is 100% standby,
        //    with mild predictive over-burn across the combined pool (`weight > 0.65`, e.g. ~0.80..0.90).
        //    Must NOT treat as low_quota emergency, must keep budget_state='healthy', and emit 0 notices!
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, weekly_resets_at, source, created_at)
             VALUES ('agy', 'birdwhiz', 25.0, 95.0, ?1, 'usage_cmd', ?2),
                    ('agy', 'birdwhiz', 9.8, 95.0, ?1, 'usage_cmd', ?3)",
            params![reset_bw, t_old, t_now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES ('agy', 'birdwhiz', 'gemini-4-neon-xhigh', 's0', 0, 100000000, 0, 0, 10000000, 0, ?1),
                    ('agy', 'birdwhiz', 'gemini-4-neon-xhigh', 's0', 0, 10000000, 0, 0, 1000000, 0, ?2),
                    ('agy', 'birdwhiz', 'gemini-4-neon-xhigh', 's0', 0, 9000000, 0, 0, 900000, 0, ?3)",
            params![
                (now - ChronoDuration::hours(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                (now - ChronoDuration::minutes(90)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                (now - ChronoDuration::minutes(20)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 9.8 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            [],
        )
        .unwrap();
        let rep_mild = compute_budget_report(&ws, &conn).unwrap();
        let agy_mild = rep_mild.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(agy_mild.standby_accounts_ready, 1);
        assert_eq!(agy_mild.routing_status, "MODERATE", "expected mild pool MODERATE: {:?}", agy_mild);
        assert!(agy_mild.routing_weight > PREDICTIVE_MATERIAL_WEIGHT_MAX, "expected gentle weight > 0.65: {:?}", agy_mild);
        let bw_mild = agy_mild.accounts.iter().find(|a| a.account_id == "birdwhiz").unwrap();
        assert_eq!(bw_mild.budget_state, "healthy", "mild pool pacing with 100% standby must stay healthy");
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty());
        assert!(evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::hours(2)).unwrap().is_empty());

        // 2. Heavy sustained combined-pool over-burn (`weight <= 0.65`) while `tpurtell` is STILL 100% standby:
        //    must wait >= 30m before firing ONCE, and its body must accurately name the standby account
        //    instead of falsely saying "with no standby account available"!
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES ('agy', 'birdwhiz', 'gemini-4-neon-xhigh', 's1', 0, 300000000, 0, 0, 30000000, 0, ?1)",
            params![(now - ChronoDuration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)],
        )
        .unwrap();
        let rep_heavy = compute_budget_report(&ws, &conn).unwrap();
        let agy_heavy = rep_heavy.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert!(agy_heavy.routing_weight <= PREDICTIVE_MATERIAL_WEIGHT_MAX, "expected heavy weight <= 0.65: {:?}", agy_heavy);
        assert!(evaluate_budget_notices_at(&ws, &conn, now).unwrap().is_empty(), "must wait for 30m sustain even when active account <= 20% because standby is ready");
        let n_heavy = evaluate_budget_notices_at(&ws, &conn, now + ChronoDuration::minutes(31)).unwrap();
        assert_eq!(n_heavy.len(), 1);
        assert!(!n_heavy[0].body.contains("no standby account available"), "must NOT falsely claim no standby: {}", n_heavy[0].body);
        assert!(n_heavy[0].body.contains("with standby 'tpurtell' at 100.0% ready"), "must name standby account: {}", n_heavy[0].body);
        assert!(n_heavy[0].body.contains("pool 54.9% remaining"), "must report aggregate pool remaining: {}", n_heavy[0].body);
    }

    #[test]
    fn session_rotation_notices_alert_once_refresh_and_auto_dismiss_after_rotation() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&repo).unwrap();
        let toml = r#"
[project]
name = "rot-test"
master = "claude"

[watchdog]
session_rotate_warn_mb = 1
session_rotate_warn_days = 7

[peers.codex]
vendor = "openai"
cli = "codex"
model = "gpt-6.3-astra"
plan_usd = 200

[peers.claude]
vendor = "anthropic"
cli = "claude"
model = "claude-opus-4-6"
plan_usd = 200
"#;
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(repo.clone()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        std::fs::create_dir_all(ws.peer_main_worktree("codex")).unwrap();
        std::fs::create_dir_all(ws.peer_main_worktree("claude")).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let old_ts = (now - ChronoDuration::days(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let fresh_ts = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // 1. Oversized Codex rollout (> 1 MiB) and aged Claude session (10d old, tiny size) both fire once.
        let codex_dir = home
            .join(".codex")
            .join("sessions")
            .join(format!("{:04}", now.year()))
            .join(format!("{:02}", now.month()))
            .join(format!("{:02}", now.day()));
        std::fs::create_dir_all(&codex_dir).unwrap();
        let codex_old = codex_dir.join("rollout-2026-12-01T10-00-00-old-codex.jsonl");
        let codex_wt = ws.peer_main_worktree("codex").display().to_string();
        let mut codex_body = format!(
            "{{\"timestamp\":\"{fresh_ts}\",\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{codex_wt}\"}}}}\n"
        );
        codex_body.push_str(&"x".repeat(1_200_000));
        std::fs::write(&codex_old, codex_body).unwrap();

        let claude_proj = home
            .join(".claude")
            .join("projects")
            .join(encode_claude_project_dir(&ws.peer_main_worktree("claude")));
        std::fs::create_dir_all(&claude_proj).unwrap();
        let claude_old = claude_proj.join("old-claude-sid.jsonl");
        std::fs::write(
            &claude_old,
            format!("{{\"timestamp\":\"{old_ts}\",\"type\":\"assistant\"}}\n"),
        )
        .unwrap();
        conn.execute(
            "UPDATE peers SET session_id = 'old-claude-sid' WHERE id = 'claude'",
            [],
        )
        .unwrap();

        let n1 = evaluate_session_rotation_notices_in_home(&home, &ws, &conn, now).unwrap();
        assert_eq!(n1.len(), 2, "expected one notice each for claude (age) and codex (size): {n1:?}");
        assert!(n1.iter().all(|n| n.transition == "session_rotation_due" && n.severity == "warn"));
        let codex_n = n1.iter().find(|n| n.peer_id == "codex").unwrap();
        assert!(codex_n.body.contains("peerswarm restart --peer codex --fresh"), "{}", codex_n.body);
        let claude_n = n1.iter().find(|n| n.peer_id == "claude").unwrap();
        assert!(claude_n.body.contains("10.0d >= 7d"), "{}", claude_n.body);

        // 2. Repeated tick for same sessions must NOT emit duplicates, and must refresh unread copy in place.
        let n2 = evaluate_session_rotation_notices_in_home(&home, &ws, &conn, now + ChronoDuration::hours(2)).unwrap();
        assert!(n2.is_empty(), "same session must not re-fire duplicate notices");

        // 3. Rotating both peers to fresh small sessions auto-dismisses the unread notices!
        std::thread::sleep(Duration::from_millis(20));
        let codex_new = codex_dir.join("rollout-2026-12-13T18-00-00-new-codex.jsonl");
        std::fs::write(
            &codex_new,
            format!("{{\"timestamp\":\"{fresh_ts}\",\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{codex_wt}\"}}}}\n"),
        )
        .unwrap();
        let claude_new = claude_proj.join("new-claude-sid.jsonl");
        std::fs::write(
            &claude_new,
            format!("{{\"timestamp\":\"{fresh_ts}\",\"type\":\"assistant\"}}\n"),
        )
        .unwrap();
        conn.execute(
            "UPDATE peers SET session_id = 'new-claude-sid' WHERE id = 'claude'",
            [],
        )
        .unwrap();

        let n3 = evaluate_session_rotation_notices_in_home(&home, &ws, &conn, now + ChronoDuration::hours(3)).unwrap();
        assert!(n3.is_empty());
        let unread: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM operator_notices WHERE transition = 'session_rotation_due' AND read_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unread, 0, "fresh session rotation must auto-dismiss prior rotation notices");
    }

    #[test]
    fn standby_login_required_notice_alerts_once_dedups_and_auto_clears_on_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let toml = r#"
[project]
name = "standby-login-test"
master = "claude"

[peers.claude]
vendor = "anthropic"
cli = "claude"
model = "opus"

[[peers.claude.accounts]]
id = "tpurtell"
plan_usd = 200

[[peers.claude.accounts]]
id = "vimoin"
plan_usd = 200
"#;
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(repo).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        assert!(standby_screen_needs_login("Select login method\n1. Claude account"));
        assert!(standby_screen_needs_login("Session expired. Please sign in again."));
        assert!(is_standby_login_required_note(STANDBY_LOGIN_REQUIRED_NOTE));
        assert!(!is_standby_login_required_note("timed out waiting for standby CLI prompt"));

        // 1. First login-required detection emits one warn notice.
        let rec1 = emit_standby_login_required_notice(
            &ws,
            &conn,
            "claude",
            "tpurtell",
            STANDBY_LOGIN_REQUIRED_NOTE,
        )
        .unwrap()
        .expect("first standby login failure must emit notice");
        assert_eq!(rec1.transition, "standby_login_required");
        assert_eq!(rec1.severity, "warn");
        assert_eq!(rec1.account, "tpurtell");
        assert!(rec1.title.contains("tpurtell") && rec1.title.contains("login"));
        assert!(rec1.body.contains("credentials expired or require login"));

        // 2. Repeated hourly probe failures must NOT emit duplicate notices.
        let rec2 = emit_standby_login_required_notice(
            &ws,
            &conn,
            "claude",
            "tpurtell",
            STANDBY_LOGIN_REQUIRED_NOTE,
        )
        .unwrap();
        assert!(rec2.is_none(), "repeat standby login failures must dedupe");
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM operator_notices WHERE transition = 'standby_login_required' AND read_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);

        // 3. A successful reading for `claude[tpurtell]` auto-dismisses the notice and re-arms it.
        let ok_reading = ParsedUsage {
            weekly_remaining_pct: Some(100.0),
            source: "standby_probe".to_string(),
            ..Default::default()
        };
        record_usage_snapshot_at(&conn, "claude", "tpurtell", &ok_reading, now_iso()).unwrap();
        let unread_after: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM operator_notices WHERE transition = 'standby_login_required' AND read_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unread_after, 0, "fresh standby reading must auto-dismiss login notice");

        // 4. If credentials expire again later, notice re-arms and fires cleanly.
        let rec3 = emit_standby_login_required_notice(
            &ws,
            &conn,
            "claude",
            "tpurtell",
            STANDBY_LOGIN_REQUIRED_NOTE,
        )
        .unwrap();
        assert!(rec3.is_some(), "notice must re-arm after prior recovery");
    }

    #[test]
    fn estimate_empirical_rate_rejects_same_cycle_backfill_and_wrong_cycle_spikes() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 15, 25, 0).unwrap();
        let cur_reset = "2026-12-01T19:41:15Z";
        let wrong_reset = "2026-11-30T13:57:34Z";

        // Reproduces exact live Codex failure mode:
        // 78% (status_bar) -> 77% -> 67% -> stray 100% (wrong reset) -> 24% ->
        // midnight backfilled jsonl rows (54%..30% sharing cur_reset!) -> 17%.
        let snaps: &[(&str, f64, Option<&str>, &str)] = &[
            ("2026-11-29T06:21:35Z", 78.0, None, "status_bar"),
            ("2026-11-29T08:41:17Z", 77.0, Some(cur_reset), "jsonl"),
            ("2026-11-30T13:43:40Z", 67.0, Some(cur_reset), "jsonl"),
            ("2026-11-30T13:57:59Z", 100.0, Some(wrong_reset), "jsonl"),
            ("2026-11-30T23:52:14Z", 24.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T00:00:00Z", 54.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T00:00:00Z", 48.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T00:00:00Z", 34.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T00:00:00Z", 30.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T01:28:36Z", 22.0, Some(cur_reset), "jsonl"),
            ("2026-12-01T15:24:02Z", 17.0, None, "status_bar"),
        ];
        for (ts, pct, rst, src) in snaps {
            conn.execute(
                "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, weekly_resets_at, source, created_at) VALUES ('codex', 'default', ?1, ?2, ?3, ?4)",
                params![pct, rst, src, ts],
            ).unwrap();
        }
        // Total tokens across Nov 29..Dec 01 = 5.0935B; only 737M after midnight Dec 01.
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at) VALUES ('codex', 'default', 0, 4356500000, 0, 0, 0, '2026-11-30T18:00:00Z'), ('codex', 'default', 0, 737000000, 0, 0, 0, '2026-12-01T12:00:00Z')",
            [],
        ).unwrap();

        let emp = estimate_empirical_rate(&conn, "codex", "default", Some("gpt-6.2-sol"), now)
            .unwrap()
            .expect("calibrated empirical rate");
        assert!((emp.net_pct_drop - 61.0).abs() < 1e-6, "expected 78-17=61% drop, got {:?}", emp);
        assert!(
            (emp.tokens_per_pct - 83_500_000.0).abs() < 10_000.0,
            "expected ~83.5M/1% (not 19.9M backfill artifact), got {:?}",
            emp
        );
        // All cache_read on gpt-6.2-sol ($0.10/M) -> 83.5M * $0.10/M = $8.35/1%
        assert!(
            (emp.usd_per_pct - 8.35).abs() < 0.05,
            "expected ~$8.35/1%, got {:?}",
            emp
        );
    }

    #[test]
    fn reactive_30m_3h_24h_blend_responds_to_bursts_and_cooldowns() {
        // Steady 100M/hr across all windows -> exact 100M/hr
        let steady = blended_tokens_per_hr(50_000_000, 300_000_000, 2_400_000_000);
        assert!((steady - 100_000_000.0).abs() < 1.0, "steady={steady}");
        // Sudden cool-down (idle for 30m) drops immediately by >45%
        let cooled = blended_tokens_per_hr(0, 250_000_000, 2_350_000_000);
        assert!(cooled < 52_000_000.0, "cooled={cooled}");
        // Idle for 3h drops by 80% (never snaps back up to 100% of stale 24h mean!)
        let idle_3h = blended_tokens_per_hr(0, 0, 2_400_000_000);
        assert!((idle_3h - 20_000_000.0).abs() < 1.0, "idle_3h={idle_3h}");
        // Sudden burst from cold idle spikes above 100M/hr within 30m
        let burst = blended_tokens_per_hr(100_000_000, 100_000_000, 100_000_000);
        assert!(burst > 100_000_000.0, "burst={burst}");
    }

    #[test]
    fn throttle_override_unlocks_moderate_and_conserve_but_preserves_exhausted() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let reset = (Utc::now() + ChronoDuration::hours(48)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // At 4% (hard 5% floor) -> CONSERVE normally
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, five_hour_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'claude' AND account_id = 'default'",
            params![reset, now_iso()],
        ).unwrap();
        let rep0 = compute_budget_report(&ws, &conn).unwrap();
        let c0 = rep0.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert_eq!(c0.routing_status, "CONSERVE");
        assert!(!c0.throttle_override);

        // Enable override -> FULL (weight=1.0), mode="override"
        set_throttle_override(&ws, &conn, "claude", true, Some("burn before saved reset")).unwrap();
        let rep1 = compute_budget_report(&ws, &conn).unwrap();
        let c1 = rep1.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert_eq!(c1.routing_status, "FULL");
        assert!((c1.routing_weight - 1.0).abs() < 1e-6);
        assert!(c1.throttle_override);
        assert_eq!(c1.pacing.as_ref().unwrap().throttle_mode, "override");

        // True exhaustion (0%) is NEVER overridden
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 0.0, exhausted = 1 WHERE peer_id = 'claude' AND account_id = 'default'",
            [],
        ).unwrap();
        let rep2 = compute_budget_report(&ws, &conn).unwrap();
        let c2 = rep2.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert_eq!(c2.routing_status, "EXHAUSTED");
        assert!((c2.routing_weight - 0.0).abs() < 1e-6);

        // Restore throttle override off -> back to CONSERVE at 4%
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, exhausted = 0 WHERE peer_id = 'claude' AND account_id = 'default'",
            [],
        ).unwrap();
        set_throttle_override(&ws, &conn, "claude", false, None).unwrap();
        let rep3 = compute_budget_report(&ws, &conn).unwrap();
        let c3 = rep3.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert_eq!(c3.routing_status, "CONSERVE");
        assert!(!c3.throttle_override);
    }

    #[test]
    fn throttle_override_auto_clears_on_weekly_reset_or_quota_jump() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"codex\"\n\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.3-astra\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset1 = (now + ChronoDuration::hours(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset2 = (now + ChronoDuration::days(7)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // 1. Enable override at 15% remaining with reset1 in +12h -> active.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 15.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset1, now_s],
        )
        .unwrap();
        set_throttle_override(&ws, &conn, "codex", true, Some("burn before reset")).unwrap();
        let rep1 = compute_budget_report(&ws, &conn).unwrap();
        assert!(rep1.peers[0].throttle_override);

        // 2. Weekly reset window advances by +7d -> override auto-clears!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset2, now_s],
        )
        .unwrap();
        let rep2 = compute_budget_report(&ws, &conn).unwrap();
        assert!(
            !rep2.peers[0].throttle_override,
            "override must auto-clear once weekly reset window advances"
        );
        assert!(!is_throttle_override_enabled(&conn, "codex"));

        // 3. Re-enable with undated account (no resets_at) at 20%, then jump to 95% -> auto-clears!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 20.0, weekly_resets_at = NULL, last_checked_at = ?1 WHERE peer_id = 'codex'",
            params![now_s],
        )
        .unwrap();
        set_throttle_override(&ws, &conn, "codex", true, Some("undated override")).unwrap();
        assert!(compute_budget_report(&ws, &conn).unwrap().peers[0].throttle_override);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 95.0, last_checked_at = ?1 WHERE peer_id = 'codex'",
            params![now_s],
        )
        .unwrap();
        assert!(
            !compute_budget_report(&ws, &conn).unwrap().peers[0].throttle_override,
            "override must auto-clear when weekly remaining jumps >=20% on reset"
        );

        // 4. Re-enable with resets_at already in the past (>60s ago) -> auto-clears!
        let past_reset = (now - ChronoDuration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 40.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![past_reset, now_s],
        )
        .unwrap();
        set_throttle_override(&ws, &conn, "codex", true, Some("stale reset")).unwrap();
        assert!(
            !compute_budget_report(&ws, &conn).unwrap().peers[0].throttle_override,
            "override must auto-clear once past recorded weekly reset"
        );
    }

    #[test]
    fn model_pricing_and_dollar_cost_weight_input_cache_output_accurately() {
        // Opus 5.5: $4 in, $0.20 cr, $5 cw, $20 out
        let opus_cr = token_cost_usd("claude", "claude-opus-5-5", None, 0, 1_000_000, 0, 0);
        let opus_out = token_cost_usd("claude", "claude-opus-5-5", None, 0, 0, 0, 1_000_000);
        let opus_mix = token_cost_usd("claude", "claude-opus-5-5", None, 1_000_000, 10_000_000, 1_000_000, 1_000_000);
        assert!((opus_cr - 0.20).abs() < 1e-6);
        assert!((opus_out - 20.0).abs() < 1e-6);
        assert!((opus_mix - 31.0).abs() < 1e-6); // 4 + 2 + 5 + 20 = $31

        // Fable 5.2 ($8/$0.20/$10/$40) is 2x Opus output
        let fable_out = token_cost_usd("claude", "claude-fable-5-2", None, 0, 0, 0, 1_000_000);
        assert!((fable_out - 40.0).abs() < 1e-6);

        // Generic "codex" row falls back cleanly to peer_default_model ("gpt-6.2-sol": $2/$0.10/$2/$10)
        let sol = token_cost_usd("codex", "codex", Some("gpt-6.2-sol"), 1_000_000, 10_000_000, 0, 1_000_000);
        assert!((sol - 13.0).abs() < 1e-6); // 2 + 1 + 10 = $13
        let astra = token_cost_usd("codex", "gpt-6.2-astra", Some("gpt-6.2-sol"), 1_000_000, 10_000_000, 0, 1_000_000);
        assert!((astra - 52.0).abs() < 1e-6); // 8 + 4 + 40 = $52 (4x Sol!)

        // Gemini 4 Neon ($3/$0.15/$3/$15) vs Hydrogen ($1.5/$0.075/$1.5/$7.5)
        let neon = token_cost_usd("agy", "gemini-4-neon-high", None, 1_000_000, 10_000_000, 0, 1_000_000);
        let hydro = token_cost_usd("agy", "gemini-4-hydrogen-tiered-xhigh", None, 1_000_000, 10_000_000, 0, 1_000_000);
        assert!((neon - 19.5).abs() < 1e-6);
        assert!((hydro - 9.75).abs() < 1e-6);

        // Haiku 5.5 & GPT-6 Luna ($0.10/$0.01/$0.125/$0.50) vs Haiku 4.5 ($1/$0.10/$1.25/$5) vs Terra ($1/$0.05/$1.25/$5)
        let haiku55 = token_cost_usd("claude", "anthropic/claude-haiku-5.5", None, 1_000_000, 10_000_000, 1_000_000, 1_000_000);
        assert!((haiku55 - 0.825).abs() < 1e-6); // 0.10 + 0.10 + 0.125 + 0.50
        let haiku45 = token_cost_usd("claude", "anthropic/claude-haiku-4.5", None, 1_000_000, 10_000_000, 1_000_000, 1_000_000);
        assert!((haiku45 - 8.25).abs() < 1e-6);
        let luna = token_cost_usd("codex", "openai/gpt-6-luna", None, 1_000_000, 10_000_000, 1_000_000, 1_000_000);
        assert!((luna - 0.825).abs() < 1e-6);
        let terra = token_cost_usd("codex", "openai/gpt-6.1-terra", None, 1_000_000, 10_000_000, 0, 1_000_000);
        assert!((terra - 6.5).abs() < 1e-6); // 1.0 + 0.5 + 5.0
        let inkling = token_cost_usd("ocr", "thinkingmachines/inkling-2-small", None, 1_000_000, 10_000_000, 0, 1_000_000);
        assert!((inkling - 0.95).abs() < 1e-6); // 0.15 + 0.30 + 0.50
    }

    #[test]
    fn dollar_weighted_pacing_distinguishes_expensive_output_from_cheap_cache_reads() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 16, 0, 0).unwrap();
        let reset = (now + ChronoDuration::hours(60)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let acc = mk_acct("claude", "vimoin", 200.0, true, Some(50.0), Some(reset), Some(90.0), None);
        // Target rate to hit 5% reserve in 60h = 45/60 = 0.75%/hr ($22.50/hr at $30/1%).
        let emp = EmpiricalRate {
            tokens_per_pct: 100_000_000.0,
            usd_per_pct: 30.0,
            net_pct_drop: 20.0,
            sample_hours: 24.0,
        };
        // Exact SAME raw token volume (100M tok/hr: 50M/30m, 300M/3h, 2400M/24h):
        // Case A: cache-read heavy ($15/hr -> 0.50%/hr <= 0.75%/hr target) -> FULL!
        let dec_cache = evaluate_pool_pacing_and_throttle(
            &[acc.clone()], Some(&acc), Some(50.0), false, &[], false, Some(&emp),
            50_000_000, 300_000_000, 2_400_000_000,
            7.5, 45.0, 360.0,
            5.0, 5.0, 15.0, 3.0, 1.0, now,
        );
        assert_eq!(dec_cache.routing_status, "FULL", "cheap cache-heavy burn should stay FULL: {:?}", dec_cache);
        assert!((dec_cache.pacing.actual_rate_pct_per_hr.unwrap() - 0.50).abs() < 0.02);
        assert!((dec_cache.pacing.actual_usd_per_hr.unwrap() - 15.0).abs() < 0.1);

        // Case B: SAME raw token volume, but output/cache-write heavy ($150/hr -> 5.0%/hr >> 0.75%/hr target) -> CONSERVE!
        let dec_output = evaluate_pool_pacing_and_throttle(
            &[acc.clone()], Some(&acc), Some(50.0), false, &[], false, Some(&emp),
            50_000_000, 300_000_000, 2_400_000_000,
            75.0, 450.0, 3600.0,
            5.0, 5.0, 15.0, 3.0, 1.0, now,
        );
        assert!(
            matches!(dec_output.routing_status.as_str(), "CONSERVE" | "MODERATE"),
            "expensive output-heavy burn must throttle even at identical raw token count: {:?}",
            dec_output
        );
        assert!((dec_output.pacing.actual_rate_pct_per_hr.unwrap() - 5.0).abs() < 0.02);
        assert!(dec_output.routing_weight < 0.50);
    }

    #[test]
    fn openrouter_refresh_forces_new_hourly_reading_and_preserves_failed_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 8, 0, 0).unwrap();
        let at = |minutes| now + ChronoDuration::minutes(minutes);
        let read = |usage: Option<f64>, credits: Option<f64>| move |url: &str| {
            if url == "https://openrouter.ai/api/v1/key" {
                usage.map(|n| serde_json::json!({"data":{"usage": n, "usage_daily": n, "byok_usage_daily": 0.5}}))
            } else {
                assert_eq!(url, "https://openrouter.ai/api/v1/credits");
                credits.map(|n| serde_json::json!({"data":{"total_credits": 100.0, "total_usage": n}}))
            }
        };
        let poll = |minute, force, key, credits| poll_openrouter_hourly_snapshot_with(&conn, force, at(minute), read(key, credits)).unwrap();
        let report = || compute_openrouter_usage_report(&conn, 24).unwrap();
        assert!(poll(0, false, Some(1.0), Some(1.0)));
        assert!(!poll_openrouter_hourly_snapshot_with(&conn, false, at(1), |_| panic!("hourly poll should skip")).unwrap());
        assert!(poll(2, true, Some(2.0), Some(2.0)));
        let rep = report();
        assert_eq!(rep.key_usage_daily_usd, Some(2.0));
        assert_eq!(rep.credits_remaining_usd, Some(98.0));
        assert_eq!(rep.key_observed_at.as_deref(), Some(observed_iso(at(2)).as_str()));
        assert_eq!(rep.credits_observed_at, rep.key_observed_at);
        assert!(rep.key_refreshed && rep.credits_refreshed);

        // A rotated ordinary API key may permanently lose /credits. Repeated manual and
        // scheduled partial polls must update the key, preserve old credits and mark them stale.
        for (minute, usage, force) in [(3, 0.1, true), (4, 0.2, true), (60, 0.3, false), (120, 0.4, false)] {
            assert!(poll(minute, force, Some(usage), None));
            let rep = report();
            assert_eq!(rep.snapshot_at.as_deref(), Some(observed_iso(at(minute)).as_str()));
            assert_eq!(rep.key_observed_at, rep.snapshot_at);
            assert_eq!(rep.key_usage_daily_usd, Some(usage));
            assert_eq!(rep.credits_remaining_usd, Some(98.0));
            assert_eq!(rep.credits_observed_at.as_deref(), Some(observed_iso(at(2)).as_str()));
            assert!(rep.key_refreshed && !rep.credits_refreshed);
        }
        let before_failure = serde_json::to_value(report()).unwrap();
        assert!(!poll(121, true, None, None));
        assert!(!poll_openrouter_hourly_snapshot_with(&conn, true, at(122), |_| Some(serde_json::json!({"data": {}}))).unwrap());
        assert_eq!(serde_json::to_value(report()).unwrap(), before_failure);

        // The reverse partial failure advances credits without relabeling key data, in the
        // same hour and then across hours. Both recover when the endpoints respond again.
        for minute in [123, 180] {
            assert!(poll(minute, true, None, Some(3.0)));
            let rep = report();
            assert_eq!(rep.credits_remaining_usd, Some(97.0));
            assert_eq!(rep.credits_observed_at, rep.snapshot_at);
            assert_eq!(rep.key_usage_daily_usd, Some(0.4));
            assert_eq!(rep.key_observed_at.as_deref(), Some(observed_iso(at(120)).as_str()));
            assert!(!rep.key_refreshed && rep.credits_refreshed);
        }
        assert!(poll(181, true, Some(4.0), Some(4.0)));
        let rep = report();
        assert_eq!(rep.key_usage_daily_usd, Some(4.0));
        assert_eq!(rep.credits_remaining_usd, Some(96.0));
        assert_eq!(rep.key_observed_at, rep.snapshot_at);
        assert_eq!(rep.credits_observed_at, rep.snapshot_at);
        assert!(rep.key_refreshed && rep.credits_refreshed);

        // Stale telemetry can outlive the 14-day history without growing it indefinitely.
        // Age out all ordinary history while protecting only the newest row for each endpoint.
        for minute in [14 * 24 * 60 + 240, 29 * 24 * 60 + 240] {
            assert!(poll(minute, false, Some(5.0), None));
            let rep = report();
            assert_eq!(rep.key_usage_daily_usd, Some(5.0));
            assert_eq!(rep.credits_remaining_usd, Some(96.0));
            assert_eq!(rep.credits_observed_at.as_deref(), Some(observed_iso(at(181)).as_str()));
            assert!(rep.key_refreshed && !rep.credits_refreshed);
            let rows: i64 = conn.query_row("SELECT COUNT(*) FROM openrouter_hourly_snapshots", [], |r| r.get(0)).unwrap();
            assert_eq!(rows, 2, "only the current row and the last credits row survive");
        }
        assert!(poll(29 * 24 * 60 + 241, true, Some(6.0), Some(6.0)));
        let rep = report();
        assert_eq!(rep.credits_remaining_usd, Some(94.0));
        assert!(rep.key_refreshed && rep.credits_refreshed);
        let rows: i64 = conn.query_row("SELECT COUNT(*) FROM openrouter_hourly_snapshots", [], |r| r.get(0)).unwrap();
        assert_eq!(rows, 1, "old retained row is pruned once both endpoints recover");

        // Ordinary key without credits access from the start (never claim a credit reading).
        conn.execute("DELETE FROM openrouter_hourly_snapshots", []).unwrap();
        for minute in [0, 1, 60] {
            assert!(poll(minute, true, Some(5.0), None));
            let rep = report();
            assert_eq!(rep.key_usage_daily_usd, Some(5.0));
            assert_eq!(rep.credits_remaining_usd, None);
            assert_eq!(rep.credits_observed_at, None);
            assert!(rep.key_refreshed && !rep.credits_refreshed);
        }
    }

    #[test]
    fn utility_usage_pie_and_openrouter_ocr_ingestion_track_areas_models_and_cache_hits() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[budget]\nstandby_probe_interval_secs = 21600\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let t_old = (now - ChronoDuration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_now = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // 1. Historical unmetered summarizer_calls before metering started -> blended cleanly
        conn.execute(
            "INSERT INTO summarizer_calls (entity_type, entity_id, ok, created_at, finished_at) VALUES ('mail', '1', 1, ?1, ?1), ('pulse', 'live', 1, ?1, ?1)",
            params![t_old],
        ).unwrap();

        // 2. Metered DeepSeek utility calls via OpenRouter:
        //    - One with explicit OR cost
        //    - One BYOK row with cost_usd = 0.0 (must fall back to listed DeepSeek rates!)
        let u1 = crate::summarizer::ChatCallUsage {
            input_tokens: 1_000,
            cache_read_tokens: 9_000,
            cache_write_tokens: 0,
            output_tokens: 200,
            cost_usd: Some(0.0006),
            generation_id: None,
        };
        crate::summarizer::record_utility_usage(
            &conn, "utility", "followups", "followup",
            "https://openrouter.ai/api/v1", "deepseek/deepseek-v4.1-flash-1017",
            &u1, true, None, Some(&t_now),
        ).unwrap();
        let u2_byok = crate::summarizer::ChatCallUsage {
            input_tokens: 100_000,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 10_000,
            cost_usd: Some(0.0),
            generation_id: None,
        };
        crate::summarizer::record_utility_usage(
            &conn, "utility", "mail_chat", "mail",
            "https://openrouter.ai/api/v1", "deepseek/deepseek-v4.1-flash-1017",
            &u2_byok, true, None, Some(&t_now),
        ).unwrap();

        // 3. Synthetic OCR run dir with BOTH OpenRouter-inclusive and Anthropic-disjoint lines
        let run_dir = tmp.path().join("ocr-run-1");
        let sess_dir = run_dir.join("ocr-home/sessions/repo");
        std::fs::create_dir_all(&sess_dir).unwrap();
        let jsonl = format!(
            "{{\"model\":\"openai/gpt-6.2-sol\",\"sessionId\":\"s1\",\"uuid\":\"u1\",\"timestamp\":\"{t_now}\",\"usage\":{{\"prompt_tokens\":10000,\"cache_read_tokens\":8000,\"cache_write_tokens\":0,\"completion_tokens\":500}}}}\n\
             {{\"model\":\"anthropic/claude-sonnet-5.5\",\"sessionId\":\"s1\",\"uuid\":\"u2\",\"timestamp\":\"{t_now}\",\"usage\":{{\"prompt_tokens\":500,\"cache_read_tokens\":20000,\"cache_write_tokens\":1000,\"completion_tokens\":400}}}}\n"
        );
        std::fs::write(sess_dir.join("s1.jsonl"), jsonl).unwrap();

        // 4. Synthetic OCR direct official DeepSeek fallback run dir (config.json has only `llm`,
        //    model is bare `deepseek-flash`). Even if caller passes OpenRouter api_base (like
        //    `sync_ocr_openrouter_usage` does), it MUST be classified as official DeepSeek,
        //    excluded from OpenRouter models, and counted in `official_deepseek_cost_usd` + `ocr_fallback`.
        let fb_dir = tmp.path().join("ocr-run-fallback");
        let fb_sess = fb_dir.join("ocr-home/sessions/repo");
        std::fs::create_dir_all(&fb_sess).unwrap();
        std::fs::write(fb_dir.join("ocr-home/config.json"), "{\"llm\":{\"timeout_sec\":300}}").unwrap();
        let fb_jsonl = format!(
            "{{\"model\":\"deepseek-flash\",\"sessionId\":\"s2\",\"uuid\":\"u3\",\"timestamp\":\"{t_now}\",\"usage\":{{\"prompt_tokens\":1000000,\"cache_read_tokens\":500000,\"cache_write_tokens\":0,\"completion_tokens\":100000}}}}\n"
        );
        std::fs::write(fb_sess.join("s2.jsonl"), fb_jsonl).unwrap();

        assert_eq!(ingest_ocr_run_dir_usage(&conn, &run_dir, "https://openrouter.ai/api/v1", "openai/gpt-6.2-sol").unwrap(), 2);
        // Repeat ingest must be idempotent (deduplicated by ref_id)!
        let _ = ingest_ocr_run_dir_usage(&conn, &run_dir, "https://openrouter.ai/api/v1", "openai/gpt-6.2-sol").unwrap();
        assert_eq!(ingest_ocr_run_dir_usage(&conn, &fb_dir, "https://openrouter.ai/api/v1", "openrouter/unknown").unwrap(), 1);

        let rep = compute_budget_report(&ws, &conn).unwrap();
        assert_eq!(rep.standby_probe_interval_secs, 21600);
        // Utility pie includes historical mail_chat + status_pulse + metered followups + metered mail_chat + ocr_fallback
        assert_eq!(rep.utility_usage.total_calls, 5);
        assert!(rep.utility_usage.has_unmetered_history);
        let follow = rep.utility_usage.areas.iter().find(|a| a.area == "followups").unwrap();
        assert_eq!(follow.calls, 1);
        assert_eq!(follow.cache_hit_pct, Some(90.0));
        assert!(rep.utility_usage.areas.iter().any(|a| a.area == "mail_chat" && a.calls == 2));
        assert!(rep.utility_usage.areas.iter().any(|a| a.area == "status_pulse" && a.calls == 1));
        let ocr_fb = rep.utility_usage.areas.iter().find(|a| a.area == "ocr_fallback").unwrap();
        assert_eq!(ocr_fb.calls, 1);
        assert_eq!(ocr_fb.cache_hit_pct, Some(50.0));
        // OR DeepSeek cost = 0.0006 + listed(100k in * 0.28 + 10k out * 0.42 = 0.0322) = 0.0328
        assert!((rep.utility_usage.openrouter_deepseek_cost_usd - 0.0328).abs() < 0.0005, "or ds cost={}", rep.utility_usage.openrouter_deepseek_cost_usd);
        // Official DeepSeek listed-rate spend = 500k in * 0.28 + 500k cache * 0.028 + 100k out * 0.42 = 0.1960
        assert!((rep.utility_usage.official_deepseek_cost_usd - 0.1960).abs() < 0.0005, "off ds cost={}", rep.utility_usage.official_deepseek_cost_usd);

        // OpenRouter 24h table has ONLY the 3 OpenRouter models (NO bare `deepseek-flash`!), deduped to 4 calls!
        assert_eq!(rep.openrouter_usage.total_24h_calls, 4, "repeat OCR ingest must deduplicate & exclude official fallback: {:?}", rep.openrouter_usage);
        assert!(!rep.openrouter_usage.models.iter().any(|m| m.model == "deepseek-flash"), "official deepseek-flash must not leak into OpenRouter table");
        let ds_or = rep.openrouter_usage.models.iter().find(|m| m.model == "deepseek/deepseek-v4.1-flash-1017").unwrap();
        assert_eq!(ds_or.calls, 2);
        assert!((ds_or.cost_usd - 0.0328).abs() < 0.0005, "BYOK 0-cost row must compute listed-rate cost: {:?}", ds_or);
        let sol = rep.openrouter_usage.models.iter().find(|m| m.model == "openai/gpt-6.2-sol").unwrap();
        assert_eq!(sol.input_tokens, 2000); // 10000 - 8000 cached
        assert_eq!(sol.cache_read_tokens, 8000);
        assert_eq!(sol.cache_hit_pct, Some(80.0));
        let son = rep.openrouter_usage.models.iter().find(|m| m.model == "anthropic/claude-sonnet-5.5").unwrap();
        assert_eq!(son.input_tokens, 500); // disjoint Anthropic input_tokens preserved!
        assert_eq!(son.cache_read_tokens, 20000);
        assert!(son.cache_hit_pct.unwrap() > 90.0);
        assert_eq!(rep.openrouter_usage.hourly.len(), 1);
    }

    #[test]
    fn parse_agy_usage_json_extracts_exact_fractions_resets_and_ignores_epoch_zero() {
        let now = Utc.with_ymd_and_hms(2026, 12, 3, 3, 26, 0).unwrap();
        let raw = "\r⠋ Fetching usage...\r{\"conversation_id\":\"\",\"status\":\"SUCCESS\",\"command\":{\"name\":\"usage\",\"data\":{\"groups\":[{\"name\":\"Gemini Models\",\"buckets\":[{\"id\":\"gemini-weekly\",\"window\":\"weekly\",\"remaining_fraction\":0.5547010898590088,\"reset_time\":\"2026-12-08T06:06:31Z\"},{\"id\":\"gemini-5h\",\"window\":\"5h\",\"remaining_fraction\":0.9739202260971069,\"reset_time\":\"2026-12-03T08:06:31Z\"}]},{\"name\":\"Claude and GPT models\",\"buckets\":[{\"id\":\"3p-weekly\",\"window\":\"weekly\",\"remaining_fraction\":1,\"reset_time\":\"1970-01-01T00:00:00Z\"}]}]}}}";
        let parsed = parse_agy_usage_json(raw, now).unwrap();
        assert_eq!(parsed.weekly_remaining_pct, Some(55.47));
        assert_eq!(parsed.five_hour_remaining_pct, Some(97.39));
        assert_eq!(parsed.weekly_resets_at.as_deref(), Some("2026-12-08T06:06:31Z"));
        assert_eq!(parsed.five_hour_resets_at.as_deref(), Some("2026-12-03T08:06:31Z"));
        assert_eq!(parsed.secondary_pool_remaining_pct, Some(100.0));
        assert!(!parsed.exhausted);

        let exhausted_raw = r#"{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-weekly","window":"weekly","remaining_fraction":0.42,"reset_time":"2026-12-08T06:06:31Z"},{"id":"gemini-5h","window":"5h","remaining_fraction":0.0,"reset_time":"2026-12-03T08:06:31Z"}]}]}}}"#;
        let exh = parse_agy_usage_json(exhausted_raw, now).unwrap();
        assert_eq!(exh.weekly_remaining_pct, Some(42.0));
        assert_eq!(exh.five_hour_remaining_pct, Some(0.0));
        assert!(exh.exhausted);
    }

    #[test]
    fn standby_account_due_triggers_on_five_hour_reset_rollover() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[budget]\nstandby_probe_interval_secs = 21600\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n\n[[peers.agy.accounts]]\nid = \"tpurtell\"\nplan_usd = 200\n\n[[peers.agy.accounts]]\nid = \"birdwhiz\"\nplan_usd = 200\nexecutable = \"agy2\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap();
        let weekly_future = (now + ChronoDuration::days(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let five_h_future = (now + ChronoDuration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let five_h_past = (now - ChronoDuration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let recent_probe = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // birdwhiz is standby, probed 1h ago (< 6h interval) with 5h=0% resetting in 2h -> NOT due yet
        set_meta(&conn, &standby_probe_key("agy", "birdwhiz"), &recent_probe).unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 60.0, weekly_resets_at = ?1, five_hour_remaining_pct = 0.0, five_hour_resets_at = ?2, last_checked_at = ?3 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![weekly_future, five_h_future, recent_probe],
        )
        .unwrap();
        assert!(!standby_account_due(&ws, &conn, "agy", "birdwhiz", now));

        // Once 5h reset passes -> IMMEDIATELY due so standby rejoins ready pool,
        // even when 5h was already 100% (so dashboard `winNow` never holds `state='reset'`
        // and hides combined projections while waiting for the 6h standby interval).
        conn.execute(
            "UPDATE accounts SET five_hour_resets_at = ?1 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![five_h_past],
        )
        .unwrap();
        assert!(standby_account_due(&ws, &conn, "agy", "birdwhiz", now));
        conn.execute(
            "UPDATE accounts SET five_hour_remaining_pct = 100.0, five_hour_resets_at = ?1 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![five_h_past],
        )
        .unwrap();
        assert!(standby_account_due(&ws, &conn, "agy", "birdwhiz", now));

        // Even if a prior probe ran 20m ago (BEFORE the reset passed 5m ago), the post-reset probe
        // is NOT blocked by the 1h retry_backoff.
        let pre_reset_attempt = (now - ChronoDuration::minutes(20)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, &standby_attempt_key("agy", "birdwhiz"), &pre_reset_attempt).unwrap();
        assert!(standby_account_due(&ws, &conn, "agy", "birdwhiz", now));

        // Once we ALREADY attempted AFTER the reset passed, a 5m post-reset backoff prevents spinning.
        let post_reset_attempt = (now - ChronoDuration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, &standby_attempt_key("agy", "birdwhiz"), &post_reset_attempt).unwrap();
        assert!(!standby_account_due(&ws, &conn, "agy", "birdwhiz", now));

        // Full (100%) rolling 5h window within 10m of expiry probes proactively BEFORE expiring,
        // provided we haven't already attempted within the last hour (so fixed-reset CLIs don't spin).
        let five_h_imminent = (now + ChronoDuration::minutes(8)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_attempt = (now - ChronoDuration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, &standby_attempt_key("agy", "birdwhiz"), &old_attempt).unwrap();
        conn.execute(
            "UPDATE accounts SET five_hour_remaining_pct = 100.0, five_hour_resets_at = ?1 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![five_h_imminent],
        )
        .unwrap();
        assert!(standby_account_due(&ws, &conn, "agy", "birdwhiz", now));
        let recent_attempt = (now - ChronoDuration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, &standby_attempt_key("agy", "birdwhiz"), &recent_attempt).unwrap();
        assert!(!standby_account_due(&ws, &conn, "agy", "birdwhiz", now));
    }

    #[test]
    fn agy_multi_account_profile_dirs_and_sibling_empirical_calibration() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let prof1 = home.join(".gemini").join("antigravity-cli");
        let prof2 = home.join(".gemini").join("antigravity-cli-birdwhiz");
        let toml = format!(
            "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n\n[[peers.agy.accounts]]\nid = \"tpurtell\"\nplan_usd = 200\nexecutable = \"agy\"\nprofile_dir = \"~/.gemini/antigravity-cli\"\n\n[[peers.agy.accounts]]\nid = \"birdwhiz\"\nplan_usd = 200\nexecutable = \"agy2\"\nprofile_dir = \"~/.gemini/antigravity-cli-birdwhiz\"\n"
        );
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let peer_main = ws.peers_dir.join("agy").join("main");
        std::fs::create_dir_all(&peer_main).unwrap();

        let peer_cfg = &ws.config.peers["agy"];
        let acc1 = peer_cfg.find_account("tpurtell").unwrap();
        let acc2 = peer_cfg.find_account("birdwhiz").unwrap();
        assert_eq!(agy_profile_dir_for_account(&home, Some(&acc1)), prof1);
        assert_eq!(agy_profile_dir_for_account(&home, Some(&acc2)), prof2);
        assert!(accounts_use_separate_agy_profiles(&home, Some(&acc1), Some(&acc2)));

        // Seed distinct transcripts in both profile dirs and verify discover_all finds both
        let t1 = agy_transcript_path_in(&prof1, "conv-primary");
        let t2 = agy_transcript_path_in(&prof2, "conv-secondary");
        std::fs::create_dir_all(t1.parent().unwrap()).unwrap();
        std::fs::create_dir_all(t2.parent().unwrap()).unwrap();
        std::fs::create_dir_all(prof1.join("cache")).unwrap();
        std::fs::create_dir_all(prof2.join("cache")).unwrap();
        std::fs::write(&t1, format!("{{\"cwd\":\"{}\"}}\n", ws.repo_root.display())).unwrap();
        std::fs::write(&t2, format!("{{\"cwd\":\"{}\"}}\n", ws.repo_root.display())).unwrap();
        std::fs::write(
            prof1.join("cache").join("last_conversations.json"),
            serde_json::json!({ peer_main.display().to_string(): "conv-primary" }).to_string(),
        )
        .unwrap();
        std::fs::write(
            prof2.join("cache").join("last_conversations.json"),
            serde_json::json!({ peer_main.display().to_string(): "conv-secondary" }).to_string(),
        )
        .unwrap();
        let all = discover_all_agy_coordinator_jsonl_files(
            &home,
            &ws,
            "agy",
            peer_cfg,
            &ws.repo_root.display().to_string(),
            None,
        );
        assert_eq!(all.len(), 2, "expected transcripts from both agy and agy2 profiles: {all:?}");

        // Verify sibling empirical $/1% fallback when freshly switched to 100% birdwhiz
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let now = Utc::now();
        let t_a = (now - ChronoDuration::hours(6)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_b = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_a = (now + ChronoDuration::days(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_b = (now + ChronoDuration::days(6)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // tpurtell burned 10% (100 -> 90%) with $180 API-equiv spend ($18/1%)
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, weekly_resets_at, source, created_at)
             VALUES ('agy', 'tpurtell', 100.0, ?1, 'usage_cmd', ?2),
                    ('agy', 'tpurtell', 90.0, ?1, 'usage_cmd', ?3)",
            params![reset_a, t_a, t_b],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, is_subagent, created_at)
             VALUES ('agy', 'tpurtell', 'gemini-4-neon-high', 10000000, 0, 0, 10000000, 0, ?1)",
            params![t_b],
        )
        .unwrap();
        // Switch active to fresh birdwhiz (100%, 0 drop history yet)
        conn.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = 'birdwhiz' THEN 1 ELSE 0 END",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'tpurtell'",
            params![reset_a, t_b],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![reset_b, t_b],
        )
        .unwrap();

        let rep = compute_budget_report(&ws, &conn).unwrap();
        let agy = rep.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(agy.total_plan_usd, 400.0);
        assert_eq!(agy.standby_accounts_ready, 1);
        assert_eq!(agy.aggregate_remaining_pct, Some(95.0));
        let pacing = agy.pacing.as_ref().unwrap();
        assert!(
            pacing.target_usd_per_hr.is_some() && pacing.actual_rate_pct_per_hr.is_some(),
            "freshly switched active account must borrow sibling empirical $/1% calibration: {:?}",
            pacing
        );
    }

    #[test]
    fn quota_reset_notice_detects_normal_and_midweek_jumps_with_filters_and_cooldown() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[[peers.agy.accounts]]
id = "tpurtell"
plan_usd = 200

[[peers.agy.accounts]]
id = "birdwhiz"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-5.4"
plan_usd = 200
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap();
        let reset_cur = (t0 + ChronoDuration::days(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_next = (t0 + ChronoDuration::days(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_old = (t0 - ChronoDuration::days(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let checked = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        let set_acct = |peer: &str, acc: &str, weekly: f64, five_h: f64, rst: &str| {
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct = ?1, five_hour_remaining_pct = ?2, weekly_resets_at = ?3, last_checked_at = ?4
                 WHERE peer_id = ?5 AND account_id = ?6",
                params![weekly, five_h, rst, checked, peer, acc],
            )
            .unwrap();
        };

        // 1. Baseline observation: 0 notices
        set_acct("agy", "tpurtell", 40.0, 20.0, &reset_cur);
        set_acct("agy", "birdwhiz", 10.0, 50.0, &reset_cur);
        set_acct("codex", "default", 35.0, 80.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0).unwrap().is_empty());

        // 2. 5h window reset alone (20% -> 100%) and small weekly noise (+2%, +9% below 95%) must stay quiet
        set_acct("agy", "tpurtell", 42.0, 100.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(2)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 40.0, 95.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(4)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 49.0, 95.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(6)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 40.0, 95.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(8)).unwrap().is_empty());

        // 3. Stale prior-cycle reading (reset timestamp regressed by 7d) must be ignored
        set_acct("agy", "tpurtell", 100.0, 100.0, &reset_old);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(9)).unwrap().is_empty());

        // 4. Surprise mid-week vendor/Twitter reset (40% -> 85%, same weekly_resets_at) -> fires!
        set_acct("agy", "tpurtell", 85.0, 100.0, &reset_cur);
        let n_mid = evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(10)).unwrap();
        assert_eq!(n_mid.len(), 1, "expected mid-week reset notice: {n_mid:?}");
        assert_eq!(n_mid[0].transition, "quota_reset");
        assert_eq!(n_mid[0].severity, "info");
        assert_eq!(n_mid[0].title, "Reset Detected for Agy (tpurtell)");
        assert_eq!(n_mid[0].url, "/#budget/agy");
        assert!(n_mid[0].body.contains("40.0% to 85.0% (+45.0%)"), "body: {}", n_mid[0].body);

        // 5. Cooldown suppresses second upward jump within 30m (85% -> 100% at +15m)
        set_acct("agy", "tpurtell", 100.0, 100.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(15)).unwrap().is_empty());

        // 6. After 31m cooldown, a two-step rise (50% -> 58% silent, then 58% -> 70% = +20%) fires once
        set_acct("agy", "tpurtell", 50.0, 90.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(42)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 58.0, 90.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(44)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 70.0, 90.0, &reset_cur);
        let n_step = evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(46)).unwrap();
        assert_eq!(n_step.len(), 1, "expected cumulative jump notice: {n_step:?}");
        assert_eq!(n_step[0].transition, "quota_reset");
        assert!(n_step[0].body.contains("50.0% to 70.0% (+20.0%)"), "body: {}", n_step[0].body);

        // 7. Near-full reset (93% -> 100%, +7% landing >= 95%) after cooldown fires
        set_acct("agy", "tpurtell", 100.0, 100.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(50)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 93.0, 95.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(80)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 100.0, 100.0, &reset_cur);
        let n_near = evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(82)).unwrap();
        assert_eq!(n_near.len(), 1);
        assert_eq!(n_near[0].transition, "quota_reset");
        assert!(n_near[0].body.contains("93.0% to 100.0% (+7.0%)"), "body: {}", n_near[0].body);

        // 8. Scheduled weekly rollover (97% -> 100%, +3% with reset advancing +7d) after cooldown fires
        set_acct("agy", "tpurtell", 97.0, 95.0, &reset_cur);
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(120)).unwrap().is_empty());
        set_acct("agy", "tpurtell", 100.0, 100.0, &reset_next);
        let n_roll = evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(122)).unwrap();
        assert_eq!(n_roll.len(), 1);
        assert_eq!(n_roll[0].transition, "quota_reset");
        assert_eq!(n_roll[0].details["reset_advanced"], true);

        // 9. Standby account (birdwhiz) + single-account peer (codex) both emit clean titles
        set_acct("agy", "birdwhiz", 100.0, 100.0, &reset_next);
        set_acct("codex", "default", 100.0, 100.0, &reset_next);
        let n_both = evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(125)).unwrap();
        assert_eq!(n_both.len(), 2, "expected standby + single-account reset notices: {n_both:?}");
        let titles: Vec<&str> = n_both.iter().map(|n| n.title.as_str()).collect();
        assert!(titles.contains(&"Reset Detected for Agy (birdwhiz)"), "titles: {titles:?}");
        assert!(titles.contains(&"Reset Detected for Codex"), "titles: {titles:?}");

        // 10. Upgrade path: existing budget_notice_state row without quota_reset_track seeds silently
        delete_meta(&conn, &quota_reset_track_key("codex", "default")).unwrap();
        assert!(evaluate_budget_notices_at(&ws, &conn, t0 + ChronoDuration::minutes(160)).unwrap().is_empty());
    }

    #[test]
    fn test_codex_subagent_activity_reactivation_and_repeat_completion() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "codex-subact"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let rollout = dir.path().join("rollout-parent.jsonl");

        let append_line = |line: &str| {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&rollout)
                .unwrap();
            writeln!(f, "{line}").unwrap();
        };
        let noop = |s: &str| s.to_string();
        let now = Utc::now();
        let t1 = (now - ChronoDuration::minutes(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t2 = (now - ChronoDuration::minutes(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t3 = (now - ChronoDuration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t4 = (now - ChronoDuration::minutes(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // 1. Subagent starts -> running, ended_at=None.
        append_line(&format!(r#"{{"timestamp":"{t1}","type":"event_msg","payload":{{"type":"item_completed","item":{{"type":"SubAgentActivity","id":"c1","kind":"started","agent_thread_id":"01a23bce-4d06","agent_path":"/root/ergo_kernels237","model":"gpt-6.2-astra","reasoning_effort":"high"}}}}}}"#));
        tail_codex_jsonl(&conn, "codex", "default", &rollout, &noop).unwrap();
        let sub = get_subagent(&conn, "codex:01a23bce-4d06").unwrap();
        assert_eq!(sub.status, "running");
        assert!(sub.ended_at.is_none());

        // 2. First completion -> completed, ended_at=t2.
        append_line(&format!(r#"{{"timestamp":"{t2}","type":"event_msg","payload":{{"type":"item_completed","item":{{"type":"SubAgentActivity","id":"c2","kind":"completed","agent_thread_id":"01a23bce-4d06","agent_path":"/root/ergo_kernels237","model":"gpt-6.2-astra","reasoning_effort":"high"}}}}}}"#));
        tail_codex_jsonl(&conn, "codex", "default", &rollout, &noop).unwrap();
        let sub = get_subagent(&conn, "codex:01a23bce-4d06").unwrap();
        assert_eq!(sub.status, "completed");
        assert_eq!(sub.ended_at.as_deref(), Some(t2.as_str()));

        // 3. Codex reopens the worker via followup_task / send_message (`interacted`) -> running again, ended_at=None!
        append_line(&format!(r#"{{"timestamp":"{t3}","type":"event_msg","payload":{{"type":"item_completed","item":{{"type":"SubAgentActivity","id":"c3","kind":"interacted","agent_thread_id":"01a23bce-4d06","agent_path":"/root/ergo_kernels237","model":"gpt-6.2-astra","reasoning_effort":"high"}}}}}}"#));
        tail_codex_jsonl(&conn, "codex", "default", &rollout, &noop).unwrap();
        let sub = get_subagent(&conn, "codex:01a23bce-4d06").unwrap();
        assert_eq!(sub.status, "running", "interacted after completion must flip status back to running");
        assert!(sub.ended_at.is_none(), "interacted after completion must clear ended_at");

        // 4. Second completion -> completed with updated ended_at=t4 (NOT stuck at t2).
        append_line(&format!(r#"{{"timestamp":"{t4}","type":"event_msg","payload":{{"type":"item_completed","item":{{"type":"SubAgentActivity","id":"c4","kind":"completed","agent_thread_id":"01a23bce-4d06","agent_path":"/root/ergo_kernels237","model":"gpt-6.2-astra","reasoning_effort":"high"}}}}}}"#));
        tail_codex_jsonl(&conn, "codex", "default", &rollout, &noop).unwrap();
        let sub = get_subagent(&conn, "codex:01a23bce-4d06").unwrap();
        assert_eq!(sub.status, "completed");
        assert_eq!(sub.ended_at.as_deref(), Some(t4.as_str()));
    }

    #[test]
    fn test_discover_codex_jsonl_includes_utc_tomorrow_and_recently_modified_older_rollout() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let repo = "/home/tj/Developer/cuteafd";
        let now = Utc::now();
        let make_file = |day: DateTime<Utc>, name: &str, cwd: &str| -> PathBuf {
            let p = home
                .join(".codex")
                .join("sessions")
                .join(format!("{:04}", day.year()))
                .join(format!("{:02}", day.month()))
                .join(format!("{:02}", day.day()))
                .join(name);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            let header = serde_json::json!({
                "timestamp": day.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                "type": "session_meta",
                "payload": { "cwd": cwd }
            });
            std::fs::write(&p, format!("{header}\n")).unwrap();
            p
        };

        // 1. Local timezone ahead of UTC (e.g. Asia/Taipei 00:00–08:00 -> folder is Utc::now() + 1 day)
        let tomorrow = make_file(
            now + ChronoDuration::days(1),
            "rollout-tomorrow-01a23d14-46b4-7483-a7f5-f3953b47b908.jsonl",
            "/home/tj/Developer/cuteafd/peerswarm.state/peers/codex/main",
        );
        // 2. Long-lived resumed coordinator rollout created 14 days ago but written to today (fresh mtime)
        let resumed = make_file(
            now - ChronoDuration::days(14),
            "rollout-resumed-01a225f7-4f37-7800-bc3b-97916eb4c348.jsonl",
            "/home/tj/Developer/cuteafd/peerswarm.state/peers/codex/main",
        );
        // 3. Different repo in tomorrow's directory must still be excluded
        let other_repo = make_file(
            now + ChronoDuration::days(1),
            "rollout-other-01a23d14-aaaa-7483-a7f5-f3953b47b908.jsonl",
            "/home/tj/Developer/other-project",
        );

        let found = discover_codex_jsonl_files(home, repo, None);
        assert!(found.contains(&tomorrow), "must discover local-tomorrow (UTC+1 day) rollout: {found:?}");
        assert!(found.contains(&resumed), "must keep discovering recently modified >7d resumed rollout: {found:?}");
        assert!(!found.contains(&other_repo), "must exclude rollouts from other repos: {found:?}");
    }

    #[test]
    fn test_codex_root_subagent_activity_does_not_misclassify_main_session() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"
[project]
name = "test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "codex"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let noop = |s: &str| s.to_string();

        let root_uuid = "01a225f7-4f37-7800-bc3b-97916eb4c348";
        let child_uuid = "01a23d14-46b4-7483-a7f5-f3953b47b908";
        let root_path = dir.path().join(format!("rollout-2026-11-29T14-21-34-{root_uuid}.jsonl"));
        let child_path = dir.path().join(format!("rollout-2026-12-04T02-04-28-{child_uuid}.jsonl"));

        // Child interacts with `/root` (the main coordinator) and emits its own tokens.
        std::fs::write(
            &child_path,
            format!(
                concat!(
                    r#"{{"timestamp":"2026-12-03T18:04:28Z","type":"session_meta","payload":{{"id":"{child}","parent_thread_id":"{root}","forked_from_id":"{root}","cwd":"/tmp/test"}}}}"#, "\n",
                    r#"{{"timestamp":"2026-12-03T18:04:29Z","type":"event_msg","payload":{{"type":"agent_message","message":"NEW_TASK do work"}}}}"#, "\n",
                    r#"{{"timestamp":"2026-12-03T18:04:30Z","type":"event_msg","payload":{{"type":"item_completed","item":{{"type":"SubAgentActivity","id":"call_root","kind":"interacted","agent_thread_id":"{root}","agent_path":"/root"}}}}}}"#, "\n",
                    r#"{{"timestamp":"2026-12-03T18:04:35Z","type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{{"total_tokens":50000}},"last_token_usage":{{"input_tokens":45000,"cached_input_tokens":40000,"output_tokens":5000,"reasoning_output_tokens":1000}}}}}}}}"#, "\n",
                ),
                root = root_uuid,
                child = child_uuid,
            ),
        )
        .unwrap();
        tail_codex_jsonl(&conn, "codex", "default", &child_path, &noop).unwrap();

        // `/root` must NOT have been inserted into `subagents`.
        assert!(
            get_subagent(&conn, &format!("codex:{root_uuid}")).is_err(),
            "agent_path=/root must never be recorded as a subagent"
        );
        // Child's token_delta must be classified as is_subagent = 1 even before parent SubAgentActivity.
        let child_is_sub: i64 = conn
            .query_row(
                "SELECT is_subagent FROM token_deltas WHERE session_id LIKE ?1",
                params![format!("%{child_uuid}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(child_is_sub, 1);

        // Even if a pre-existing DB already has a legacy `name='root'` row, root rollout stays is_subagent=0.
        upsert_subagent(
            &conn,
            &format!("codex:{root_uuid}"),
            "codex",
            "legacy",
            "root",
            "worker",
            "codex",
            None,
            None,
            "completed",
            "2026-12-03T13:38:57Z",
            0,
            None,
        )
        .unwrap();
        std::fs::write(
            &root_path,
            format!(
                concat!(
                    r#"{{"timestamp":"2026-11-29T06:21:34Z","type":"session_meta","payload":{{"id":"{root}","cwd":"/tmp/test"}}}}"#, "\n",
                    r#"{{"timestamp":"2026-12-03T18:05:00Z","type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{{"total_tokens":100000}},"last_token_usage":{{"input_tokens":90000,"cached_input_tokens":80000,"output_tokens":10000,"reasoning_output_tokens":2000}}}}}}}}"#, "\n",
                ),
                root = root_uuid,
            ),
        )
        .unwrap();
        tail_codex_jsonl(&conn, "codex", "default", &root_path, &noop).unwrap();
        let root_is_sub: i64 = conn
            .query_row(
                "SELECT is_subagent FROM token_deltas WHERE session_id LIKE ?1",
                params![format!("%{root_uuid}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(root_is_sub, 0, "root coordinator rollout must stay is_subagent=0");
    }

    #[test]
    fn test_agy_cli_usage_first_and_cancel_usage_probe_unsticks() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let fake_agy = dir.path().join("fake-agy.sh");
        std::fs::write(
            &fake_agy,
            r#"#!/usr/bin/env bash
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  printf '%s\n' '{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-weekly","window":"weekly","remaining_fraction":0.44,"reset_time":"2026-12-10T06:00:00Z"},{"id":"gemini-5h","window":"5h","remaining_fraction":0.88,"reset_time":"2026-12-04T06:00:00Z"}]}]}}}'
  exit 0
fi
exit 1
"#,
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_agy).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_agy, perms).unwrap();

        let toml = format!(
            r#"
[project]
name = "test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
executable = "{}"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
"#,
            fake_agy.display()
        );
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        // 1. Even with a 24h tmux interruption sign recorded for `agy`, `peer_usage_probe_due`
        //    must still return true so out-of-band `agy usage --json` keeps refreshing.
        set_meta(&conn, &agy_sign_key("agy"), &now_iso()).unwrap();
        assert!(
            peer_usage_probe_due(&ws, &conn, "agy", Utc::now()),
            "agy interruption sign must not block out-of-band agy usage --json probes"
        );

        // 2. Manual `try_refresh_agy_cli_budget` succeeds via `usage --json` with zero tmux session,
        //    clears the stale interruption pause, and clears live probe status.
        let res = try_refresh_agy_cli_budget(&ws, &conn, "agy").unwrap().unwrap();
        match res {
            BudgetRefreshOutcome::Refreshed { reading, .. } => {
                assert_eq!(reading.weekly_remaining_pct, Some(44.0));
                assert_eq!(reading.five_hour_remaining_pct, Some(88.0));
            }
            other => panic!("expected Refreshed from agy usage --json, got {other:?}"),
        }
        assert!(get_meta(&conn, &agy_sign_key("agy")).is_none(), "CLI refresh should clear stale tmux interruption pause");
        assert!(current_usage_probe_status(&ws, &conn, "agy").is_none());

        // 3. Watching + probing runtime state and tap-to-cancel/unstick lifecycle for Claude.
        queue_pending_usage_refresh(&conn, "claude").unwrap();
        assert!(has_pending_usage_refresh(&conn, "claude"));
        let st = current_usage_probe_status(&ws, &conn, "claude").expect("queued refresh exposes watching status");
        assert_eq!(st.state, "watching");
        assert_eq!(st.source, "manual");

        let epoch = begin_usage_probe(&ws, "claude", "manual", Some("Reading /usage…"));
        assert!(!is_usage_probe_cancelled(&ws, "claude", epoch));
        assert_eq!(current_usage_probe_status(&ws, &conn, "claude").unwrap().state, "probing");

        // Cancel aborts in-flight epoch, clears pending + cooldown + live status, sets retry reset,
        // and snoozes auto probing while overdue so the UI stops swirling immediately.
        set_meta(&conn, "budget.refresh.claude", &now_iso()).unwrap();
        let cancelled = cancel_usage_probe(&ws, &conn, "claude").unwrap();
        assert!(cancelled);
        assert!(is_usage_probe_cancelled(&ws, "claude", epoch));
        assert!(!has_pending_usage_refresh(&conn, "claude"));
        assert!(get_meta(&conn, "budget.refresh.claude").is_none());
        assert!(current_usage_probe_status(&ws, &conn, "claude").is_none());
        assert!(take_usage_probe_retry_reset(&ws, "claude"));
        assert!(is_auto_usage_probe_snoozed(&ws, "claude"));

        // Tapping Refresh again clears the auto snooze cleanly.
        clear_auto_usage_probe_snooze(&ws, "claude");
        assert!(!is_auto_usage_probe_snoozed(&ws, "claude"));
    }

    #[test]
    fn agy_pane_subagent_sync_matches_truncated_roles_and_preserves_true_model() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("agy_sub.db")).unwrap();
        let started = (Utc::now() - ChronoDuration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Real transcript row starts with alias `pro`, then child transcript resolves it to `gemini-4-hydrogen-tiered-xhigh`.
        let child_uuid = "6429b408-e866-471c-97b0-a4a82f19a419";
        let child_id = format!("agy:{child_uuid}");
        upsert_subagent(
            &conn,
            &child_id,
            "agy",
            "0a523128",
            "Ergo & LFM3 Pre-Hardware Shared-Engine Architecture Auditor (CPU-Only)",
            "self",
            "pro",
            Some("Audit Ergo & LFM3"),
            None,
            "running",
            &started,
            0,
            None,
        )
        .unwrap();

        let tr_path = tmp
            .path()
            .join("brain")
            .join(child_uuid)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        std::fs::create_dir_all(tr_path.parent().unwrap()).unwrap();
        std::fs::write(
            &tr_path,
            format!(
                "{{\"created_at\":\"{}\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\",\"input_tokens\":1000,\"cache_read_tokens\":500,\"output_tokens\":200}}\n",
                now_iso()
            ),
        )
        .unwrap();
        let (deltas, total_new) = tail_agy_jsonl(
            &conn,
            "agy",
            "tpurtell",
            &tr_path,
            true,
            &|s| s.to_string(),
        )
        .unwrap();
        assert_eq!((deltas, total_new), (1, 1700));
        let model_after_tr: String = conn
            .query_row("SELECT model FROM subagents WHERE id = ?1", params![child_id], |r| r.get(0))
            .unwrap();
        assert_eq!(model_after_tr, "gemini-4-hydrogen-tiered-xhigh");

        let child2_id = "agy:22222222-3333-4444-8555-666666666666";
        upsert_subagent(
            &conn,
            child2_id,
            "agy",
            "parent-sess",
            "Duel #11 (#264) sparkinfer-glmrt Rebase, Validation & Packaging",
            "self",
            "gemini-4-neon-xhigh",
            None,
            None,
            "running",
            &started,
            0,
            None,
        )
        .unwrap();

        // 80-column Agy pane truncates roles (including inner parens like `(#264)`) with `...`,
        // and shows another unknown-model subagent.
        let pane = concat!(
            "────────────────────────────────────────────────────────────────────────────────\n",
            "> \n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  ● Agent(self: Ergo & LFM3 Pre-Hardware Shared-Engine A...)  Running... · 3m31s\n",
            "  ● Agent(self: Duel #11 (#264) sparkinfer-glmrt Rebase,...)  Genera... · 58m43s\n",
            "  ● Agent(self: Brand New Unseen Helper Task)  Running... · 10s\n",
            "? for shortcuts         Gemini 4 Neon · xhigh · 3 subagent(s) · AI Credits: 8813\n",
        );
        sync_agy_pane_subagents(&conn, "agy", pane).unwrap();

        // Canonical rows stay `running` with true models, and NO duplicate `agy:pane:*` rows are created.
        let (st, m, toks): (String, String, i64) = conn
            .query_row(
                "SELECT status, model, total_tokens FROM subagents WHERE id = ?1",
                params![child_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((st.as_str(), m.as_str(), toks), ("running", "gemini-4-hydrogen-tiered-xhigh", 1700));
        let (st2, m2): (String, String) = conn
            .query_row(
                "SELECT status, model FROM subagents WHERE id = ?1",
                params![child2_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((st2.as_str(), m2.as_str()), ("running", "gemini-4-neon-xhigh"));
        let total_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM subagents WHERE peer_id = 'agy'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(total_rows, 3, "must not duplicate matched truncated or parenthesized subagents");

        // Unmatched pane-only fallback row must NOT falsely hardcode `gemini-4-neon`.
        let fallback_model: String = conn
            .query_row(
                "SELECT model FROM subagents WHERE id = 'agy:pane:brand-new-unseen-helper-task'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fallback_model, "unknown");
    }

    #[test]
    fn latest_gpus_for_workspace_dedupes_unaliased_local_into_canonical_host() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("peerswarm.state");
        std::fs::create_dir_all(state_dir.join("work")).unwrap();
        let mut cfg: crate::config::Config =
            toml::from_str("[project]\nname = \"test\"\nmaster = \"agy\"\n").unwrap();
        cfg.telemetry
            .host_aliases
            .insert("local".to_string(), "raptor".to_string());
        let ws = Workspace {
            repo_root: dir.path().to_path_buf(),
            config_path: dir.path().join("peerswarm.toml"),
            config: cfg,
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: state_dir.clone(),
            work_dir: state_dir.join("work"),
            db_path: state_dir.join("work").join("peerswarm.db"),
            caches_dir: state_dir.join("caches"),
            data_dir: state_dir.join("work").join("data"),
            peers_dir: state_dir.join("peers"),
            sessions_path: state_dir.join("work").join("sessions.json"),
            swarm_log_path: state_dir.join("work").join("swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        let old_ts = "2026-12-06T14:07:12Z";
        let new_ts = "2026-12-06T22:58:44Z";
        // Simulate an older fallback 'local' row followed by fresher aliased 'raptor' rows.
        conn.execute(
            "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
             VALUES ('local', 0, 'RTX PRO 6000', 0.0, 97028, 97887, 39.0, 32.0, ?1),
                    ('local', 1, 'RTX PRO 6000', 0.0, 10, 97887, 46.0, 82.0, ?1),
                    ('raptor', 0, 'RTX PRO 6000', 74.0, 50000, 97887, 61.0, 290.0, ?2),
                    ('raptor', 1, 'RTX PRO 6000', 68.0, 48000, 97887, 58.0, 270.0, ?2)",
            params![old_ts, new_ts],
        )
        .unwrap();

        assert_eq!(alias_host(&ws, "local"), "raptor");
        let gpus = latest_gpus_for_workspace(&ws, &conn).unwrap();
        assert_eq!(gpus.len(), 2, "must not duplicate local #0/#1 alongside raptor #0/#1");
        assert_eq!(gpus[0].host, "raptor");
        assert_eq!(gpus[0].gpu_index, 0);
        assert!((gpus[0].util_pct - 74.0).abs() < 1e-6);
        assert_eq!(gpus[1].host, "raptor");
        assert_eq!(gpus[1].gpu_index, 1);
        assert!((gpus[1].util_pct - 68.0).abs() < 1e-6);
    }

    #[test]
    fn standby_reset_primer_detects_resets_floating_timers_and_deduplicates_per_cycle() {
        let now = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
        let locked_midweek = now + ChronoDuration::days(3) + ChronoDuration::hours(6);
        let floating_7d = now + ChronoDuration::days(7);
        let expired_reset = now - ChronoDuration::minutes(2);

        // 1. Account not at 100% weekly -> never prime
        assert_eq!(
            standby_needs_reset_prime(Some(10.0), Some(locked_midweek), Some(85.0), Some(100.0), Some(locked_midweek), None, None, now, now),
            None
        );

        // 2. Mid-week 100% account with already-anchored non-floating reset (e.g. claude[vimoin]) -> no prime
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), Some(locked_midweek), Some(100.0), None, Some(locked_midweek), None, None, now, now),
            None
        );

        // 3. Reset transition (<95% -> 100%, or expired reset rollover -> 100%) -> ResetDetected
        assert_eq!(
            standby_needs_reset_prime(Some(3.33), Some(locked_midweek), Some(100.0), Some(100.0), Some(floating_7d), None, None, now, now),
            Some(StandbyPrimeReason::ResetDetected)
        );
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), Some(expired_reset), Some(100.0), None, Some(floating_7d), None, None, now, now),
            Some(StandbyPrimeReason::ResetDetected)
        );

        // 4. Floating reset timer at observed + 7d (agy unprimed behavior) -> FloatingResetTimer
        assert_eq!(
            standby_needs_reset_prime(None, None, Some(100.0), Some(100.0), Some(floating_7d), None, None, now, now),
            Some(StandbyPrimeReason::FloatingResetTimer)
        );

        // 5. Missing reset timer (null / epoch-0) at 100% -> MissingResetTimer
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), None, Some(100.0), Some(100.0), None, None, None, now, now),
            Some(StandbyPrimeReason::MissingResetTimer)
        );

        // 6. Forward-sliding reset timestamp across two 100% probes -> FloatingResetTimer
        let earlier_reset = now + ChronoDuration::days(6) + ChronoDuration::hours(20);
        let slid_reset = earlier_reset + ChronoDuration::hours(5);
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), Some(earlier_reset), Some(100.0), Some(100.0), Some(slid_reset), None, None, now, now),
            Some(StandbyPrimeReason::FloatingResetTimer)
        );

        // 7. 5h already partially consumed with concrete non-sliding weekly reset -> no prime
        assert_eq!(
            standby_needs_reset_prime(None, None, Some(100.0), Some(96.0), Some(now + ChronoDuration::days(6)), None, None, now, now),
            None
        );

        // 8. Deduplication: once primed this cycle, subsequent 100% probes (e.g. Claude integer 100%)
        //    do NOT re-prime until the next weekly cycle expires.
        let primed_rec = StandbyPrimeRecord {
            primed_at: (now - ChronoDuration::hours(6)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            resets_at: Some((now + ChronoDuration::days(6) + ChronoDuration::hours(18)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
        };
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), Some(floating_7d - ChronoDuration::hours(6)), Some(100.0), None, Some(floating_7d - ChronoDuration::hours(6)), Some(&primed_rec), None, now, now),
            None
        );
        // Even if floating_7d reappeared 6h later without sliding past 12h, stay suppressed:
        assert_eq!(
            standby_needs_reset_prime(Some(100.0), Some(floating_7d), Some(100.0), Some(100.0), Some(floating_7d), Some(&primed_rec), None, now, now),
            None
        );
        // Once primed_rec.resets_at expires next week -> primes again!
        let next_week = now + ChronoDuration::days(7);
        assert_eq!(
            standby_needs_reset_prime(
                Some(100.0),
                Some(now + ChronoDuration::days(6) + ChronoDuration::hours(18)),
                Some(100.0),
                None,
                Some(next_week + ChronoDuration::days(7)),
                Some(&primed_rec),
                None,
                next_week,
                next_week,
            ),
            Some(StandbyPrimeReason::ResetDetected)
        );

        // 9. 60m failed-attempt backoff blocks immediate retry.
        assert_eq!(
            standby_needs_reset_prime(
                Some(2.0),
                Some(expired_reset),
                Some(100.0),
                Some(100.0),
                Some(floating_7d),
                None,
                Some(now - ChronoDuration::minutes(20)),
                now,
                now,
            ),
            None
        );
    }

    #[test]
    fn standby_reset_primer_builds_vendor_commands_and_locks_in_floating_timer() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let state_file = bin_dir.join("primed.flag");
        let prime_log = bin_dir.join("prime.args");
        let fake_agy2 = bin_dir.join("fake-agy2");
        let locked_reset = (Utc::now() + ChronoDuration::days(6) + ChronoDuration::hours(23))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let script = format!(
            r#"#!/usr/bin/env python3
import datetime, json, os, sys
state_file = {state_file:?}
prime_log = {prime_log:?}
locked_reset = {locked_reset:?}
if len(sys.argv) >= 2 and sys.argv[1] == "usage":
    now = datetime.datetime.now(datetime.timezone.utc)
    if os.path.exists(state_file):
        w_frac, h_frac = 0.999, 0.995
        w_reset = locked_reset
        h_reset = (now + datetime.timedelta(hours=4, minutes=59)).strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        w_frac, h_frac = 1.0, 1.0
        w_reset = (now + datetime.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
        h_reset = (now + datetime.timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(json.dumps({{
        "status": "SUCCESS",
        "command": {{"name": "usage", "data": {{"groups": [
            {{"name": "Gemini Models", "buckets": [
                {{"id": "gemini-weekly", "window": "weekly", "remaining_fraction": w_frac, "reset_time": w_reset}},
                {{"id": "gemini-5h", "window": "5h", "remaining_fraction": h_frac, "reset_time": h_reset}}
            ]}}
        ]}}}}
    }}))
    sys.exit(0)
if "--print" in sys.argv:
    open(prime_log, "a").write(json.dumps(sys.argv[1:]) + "\n")
    open(state_file, "w").write("primed\n")
    print("ok")
    sys.exit(0)
sys.exit(2)
"#,
            state_file = state_file.display().to_string(),
            prime_log = prime_log.display().to_string(),
            locked_reset = locked_reset,
        );
        std::fs::write(&fake_agy2, script).unwrap();
        std::fs::set_permissions(&fake_agy2, std::fs::Permissions::from_mode(0o755)).unwrap();

        let toml = format!(
            r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[budget]
standby_probe_interval_secs = 21600
prime_standby_on_reset = true

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.agy.tiers]
fast = "gemini-4-hydrogen-xhigh"
standard = "gemini-4-neon-xhigh"
premium = "gemini-4-neon-xhigh"

[[peers.agy.accounts]]
id = "tpurtell"
plan_usd = 200

[[peers.agy.accounts]]
id = "birdwhiz"
plan_usd = 200
executable = {exe:?}

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.claude.tiers]
fast = "sonnet"
standard = "opus"
premium = "fable"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"

[peers.codex.tiers]
fast = "gpt-6.2-sol"
standard = "gpt-6.2-sol"
premium = "gpt-6.2-astra"
"#,
            exe = fake_agy2.display().to_string(),
        );
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        // 1. Verify exact minimal dummy-prompt command args for all 3 vendors
        let (_, agy_args) = build_standby_prime_args(
            &ws.config.peers["agy"],
            &ws.config.peers["agy"].effective_accounts()[1],
        )
        .unwrap();
        assert!(agy_args.windows(2).any(|w| w == ["--model", "gemini-4-hydrogen-low"]), "{agy_args:?}");
        assert!(agy_args.windows(2).any(|w| w == ["--print", "Reply with ok"]), "{agy_args:?}");

        let (_, claude_args) = build_standby_prime_args(
            &ws.config.peers["claude"],
            &ws.config.peers["claude"].effective_accounts()[0],
        )
        .unwrap();
        assert!(claude_args.contains(&"--no-session-persistence".to_string()), "{claude_args:?}");
        assert!(claude_args.windows(2).any(|w| w == ["--tools", ""]), "{claude_args:?}");
        assert!(claude_args.windows(2).any(|w| w == ["--model", "sonnet"]), "{claude_args:?}");
        assert!(claude_args.windows(2).any(|w| w == ["-p", "ok"]), "{claude_args:?}");

        let (_, codex_args) = build_standby_prime_args(
            &ws.config.peers["codex"],
            &ws.config.peers["codex"].effective_accounts()[0],
        )
        .unwrap();
        assert_eq!(codex_args[0], "exec");
        assert!(codex_args.contains(&"--ephemeral".to_string()), "{codex_args:?}");
        assert!(codex_args.windows(2).any(|w| w == ["-m", "gpt-6.2-sol"]), "{codex_args:?}");
        assert_eq!(codex_args.last().map(String::as_str), Some("Reply with ok"));

        // 2. Seed birdwhiz as standby that was previously at 2.5% (about to reset).
        let now = Utc::now();
        let prev_checked = (now - ChronoDuration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let expired = (now - ChronoDuration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 2.5, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![expired, prev_checked],
        )
        .unwrap();

        // First probe detects reset (2.5% -> 100% floating), runs dummy prompt, and re-probes locked-in reset!
        let out1 = probe_standby_account(&ws, &conn, "agy", "birdwhiz").unwrap();
        assert!(out1.probed, "{out1:?}");
        assert!(out1.primed, "expected standby reset primer to run: {out1:?}");
        assert_eq!(out1.prime_reason.as_deref(), Some("reset_detected"));
        assert_eq!(out1.weekly_resets_at.as_deref(), Some(locked_reset.as_str()));
        assert_eq!(out1.weekly_remaining_pct, Some(99.9));
        let prime_calls = std::fs::read_to_string(&prime_log).unwrap();
        assert_eq!(prime_calls.lines().count(), 1, "must invoke dummy prompt exactly once");
        assert!(prime_calls.contains("gemini-4-hydrogen-low"));

        // Second forced probe right after must NOT re-prime (timer locked & already primed this cycle)
        let out2 = probe_standby_account(&ws, &conn, "agy", "birdwhiz").unwrap();
        assert!(out2.probed);
        assert!(!out2.primed, "must not double-prime after timer started: {out2:?}");
        let prime_calls_after = std::fs::read_to_string(&prime_log).unwrap();
        assert_eq!(prime_calls_after.lines().count(), 1);

        // Verify `standby_account_due` also proactively surfaces an unprimed floating-7d standby
        // account (even within the 6h probe interval), then stops once primed.
        let _ = delete_meta(&conn, &standby_primed_key("agy", "birdwhiz"));
        let _ = delete_meta(&conn, &standby_prime_attempt_key("agy", "birdwhiz"));
        let _ = delete_meta(&conn, &standby_attempt_key("agy", "birdwhiz"));
        let recent_probe = (now - ChronoDuration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let floating_from_recent = (now - ChronoDuration::hours(1) + ChronoDuration::days(7))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, &standby_probe_key("agy", "birdwhiz"), &recent_probe).unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 100.0, five_hour_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'birdwhiz'",
            params![floating_from_recent, recent_probe],
        )
        .unwrap();
        assert!(
            standby_account_due(&ws, &conn, "agy", "birdwhiz", now),
            "unprimed standby with floating 7d timer must become due immediately"
        );
        // Config toggle `prime_standby_on_reset = false` suppresses proactive priming
        let mut ws_off = ws.clone();
        ws_off.config.budget.prime_standby_on_reset = false;
        assert!(!standby_account_due(&ws_off, &conn, "agy", "birdwhiz", now));
    }

    #[test]
    fn edf_projection_detail_reports_breach_date_on_deficit_and_unused_reset_on_surplus() {
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 13, 10, 0).unwrap();

        // 1. Deficit case (agy: tpurtell 53.9% @ 130.9h, birdwhiz 3.8% @ 56.7h, burn 1.04%/h)
        // Usable above 5% reserve = 48.9% -> breaches 5% reserve at 48.9 / 1.04 = ~47.0h from now.
        // Total raw quota = 57.7% -> hits 0% at 57.7 / 1.04 = ~55.5h (< 56.7h birdwhiz reset).
        let r_t = (now + ChronoDuration::minutes((130.9 * 60.0) as i64))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_b = (now + ChronoDuration::minutes((56.7 * 60.0) as i64))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let agy_t = mk_acct("agy", "tpurtell", 200.0, true, Some(53.9), Some(r_t), Some(82.7), None);
        let agy_b = mk_acct("agy", "birdwhiz", 200.0, false, Some(3.8), Some(r_b), Some(100.0), None);
        let emp = EmpiricalRate {
            tokens_per_pct: 80_000_000.0,
            usd_per_pct: 20.0,
            net_pct_drop: 12.0,
            sample_hours: 24.0,
        };
        // 1.04%/h * $20/1% = $20.8/h -> 30m=$10.4, 3h=$62.4, 24h=$499.2
        let dec_def = evaluate_pool_pacing_and_throttle(
            &[agy_t.clone(), agy_b.clone()],
            Some(&agy_t),
            Some(53.9),
            false,
            &[&agy_b],
            false,
            Some(&emp),
            41_600_000,
            249_600_000,
            1_996_800_000,
            10.4,
            62.4,
            499.2,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert_eq!(dec_def.routing_status, "MODERATE", "{dec_def:?}");
        assert!(dec_def.routing_reason.contains("proj 0.0% < 5% @ "), "reason={}", dec_def.routing_reason);
        assert!(!dec_def.routing_reason.contains("next reset"), "must drop duplicated next reset: {}", dec_def.routing_reason);
        let breach_dt = DateTime::parse_from_rfc3339(dec_def.pacing.projected_breach_at.as_deref().unwrap())
            .unwrap()
            .with_timezone(&Utc);
        let breach_h = (breach_dt - now).num_seconds() as f64 / 3600.0;
        assert!((breach_h - 47.0).abs() < 0.6, "expected breach ~47.0h, got {breach_h:.2}h");
        assert!(dec_def.pacing.projected_surplus_reset_at.is_none());
        let runway_h = dec_def.pacing.pool_runway_hours.unwrap();
        assert!((runway_h - 55.5).abs() < 0.6, "expected pool runway ~55.5h, got {runway_h:.2}h");
        assert!((dec_def.pacing.pool_runway_reset_hours.unwrap() - 56.7).abs() < 0.2);

        // 2. Surplus case A (claude: tpurtell 10% @ 36.8h, vimoin 100% @ 49.8h, burn 0.16%/h)
        // tpurtell clears cleanly at 36.8h; vimoin expires with ~97% unused at 49.8h -> surplus date = vimoin reset!
        let r_c1 = (now + ChronoDuration::minutes((36.8 * 60.0) as i64))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_c2 = (now + ChronoDuration::minutes((49.8 * 60.0) as i64))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let cl_t = mk_acct("claude", "tpurtell", 200.0, true, Some(10.0), Some(r_c1), None, None);
        let cl_v = mk_acct("claude", "vimoin", 200.0, false, Some(100.0), Some(r_c2.clone()), None, None);
        // 0.16%/h * $20/1% = $3.2/h -> 30m=$1.6, 3h=$9.6, 24h=$76.8
        let dec_sur = evaluate_pool_pacing_and_throttle(
            &[cl_t.clone(), cl_v.clone()],
            Some(&cl_t),
            Some(10.0),
            false,
            &[&cl_v],
            true,
            Some(&emp),
            6_400_000,
            38_400_000,
            307_200_000,
            1.6,
            9.6,
            76.8,
            5.0,
            5.0,
            15.0,
            3.0,
            1.0,
            now,
        );
        assert_eq!(dec_sur.routing_status, "FULL", "{dec_sur:?}");
        assert!(dec_sur.routing_reason.contains("pool 55.0%"), "reason={}", dec_sur.routing_reason);
        assert!(dec_sur.routing_reason.contains(">= 5% @ "), "reason={}", dec_sur.routing_reason);
        assert!(!dec_sur.routing_reason.contains("next reset"), "must drop duplicated next reset: {}", dec_sur.routing_reason);
        assert!(dec_sur.pacing.projected_breach_at.is_none());
        let sur_dt = DateTime::parse_from_rfc3339(dec_sur.pacing.projected_surplus_reset_at.as_deref().unwrap())
            .unwrap()
            .with_timezone(&Utc);
        let sur_h = (sur_dt - now).num_seconds() as f64 / 3600.0;
        assert!((sur_h - 49.8).abs() < 0.2, "surplus reset must point to vimoin (49.8h), got {sur_h:.2}h");
        let unused = dec_sur.pacing.projected_unused_pct.unwrap();
        assert!((unused - 51.0).abs() < 1.0, "expected ~51% pool unused across both accounts, got {unused}");

        // 3. Surplus case B (acct1 80% @ 48h wastes ~32%, acct2 40% @ 132h clears to 5% at 0.90%/h)
        // Binding unused reset must point to acct1's 48h reset (not acct2's 132h reset)!
        let pool_b = vec![
            PoolAccountInput { weight: 1.0, remaining_pct: 80.0, reset_hours: Some(48.0) },
            PoolAccountInput { weight: 1.0, remaining_pct: 40.0, reset_hours: Some(132.0) },
        ];
        let sim_b = simulate_edf_pool_detail(&pool_b, 0.90, 5.0);
        assert!(sim_b.min_margin_pct >= 0.0);
        assert!((sim_b.surplus_reset_hours.unwrap() - 48.0).abs() < 0.1, "got {:?}", sim_b.surplus_reset_hours);

        // 4. Tight surplus with one standby already below 5% floor (53.7% @ 130h + 3.8% @ 56h, burn 0.85%/h):
        // min_margin >= 0 -> total_cycle_unused_pct MUST stay >= 5.0% (never printing "proj 4.4% >= 5%").
        let pool_c = vec![
            PoolAccountInput { weight: 1.0, remaining_pct: 53.7, reset_hours: Some(130.0) },
            PoolAccountInput { weight: 1.0, remaining_pct: 3.8, reset_hours: Some(56.0) },
        ];
        let sim_c = simulate_edf_pool_detail(&pool_c, 0.85, 5.0);
        assert!(sim_c.min_margin_pct >= 0.0);
        assert!(sim_c.total_cycle_unused_pct >= 5.0, "got {}", sim_c.total_cycle_unused_pct);
    }

    #[test]
    fn parse_reset_time_handles_cross_year_dates_and_refuses_date_fallback_to_today() {
        let now = DateTime::parse_from_rfc3339("2026-12-28T06:38:01Z")
            .unwrap()
            .with_timezone(&Utc);

        // Claude cross-year weekly reset strings (Dec 2026 -> Jan 2027) must resolve to Jan 2027,
        // never falling through to Pattern C ("today/tomorrow at 11pm / 10am").
        for (raw, expected) in [
            ("Jan 2, 2027, 11pm (Asia/Taipei)", "2027-01-02T15:00:00Z"),
            ("Jan 2, 2027 at 11pm (Asia/Taipei)", "2027-01-02T15:00:00Z"),
            ("Jan 2, 2027 10am (Asia/Taipei)", "2027-01-02T02:00:00Z"),
            ("Jan 2, 2027, 10:30am (Asia/Taipei)", "2027-01-02T02:30:00Z"),
            ("Jan 2 2027, 11pm (Asia/Taipei)", "2027-01-02T15:00:00Z"),
            ("Sat, Jan 2, 2027, 11pm (Asia/Taipei)", "2027-01-02T15:00:00Z"),
            ("Jan 2, 11pm (Asia/Taipei)", "2027-01-02T15:00:00Z"),
            ("Dec 30, 10am (Asia/Taipei)", "2026-12-30T02:00:00Z"),
            // Codex cross-year formats
            ("3:41 AM on 2 Jan 2027 (UTC)", "2027-01-02T03:41:00Z"),
            ("3:41 AM on 2 Jan, 2027 (UTC)", "2027-01-02T03:41:00Z"),
            ("3:41 AM on Jan 2, 2027 (UTC)", "2027-01-02T03:41:00Z"),
            ("3:41 AM on 2 Jan (UTC)", "2027-01-02T03:41:00Z"),
            // Time-only today/tomorrow still works when no date cue is present
            ("5pm (Asia/Taipei)", "2026-12-28T09:00:00Z"),
            ("10am (Asia/Taipei)", "2026-12-29T02:00:00Z"),
        ] {
            assert_eq!(
                parse_reset_time(raw, now).as_deref(),
                Some(expected),
                "raw={raw:?}"
            );
        }

        // Leap-year rollover without explicit year (Dec 2027 -> Feb 29, 2028)
        let dec2027 = DateTime::parse_from_rfc3339("2027-12-28T06:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            parse_reset_time("Feb 29, 10am (Asia/Taipei)", dec2027).as_deref(),
            Some("2028-02-29T02:00:00Z")
        );

        // Fail closed: unrecognized date-bearing strings must NOT fabricate today/tomorrow
        for bad in [
            "Saturday 11pm (Asia/Taipei)",
            "2027-01-02 11pm (Asia/Taipei)",
            "11pm on foo 2027 (UTC)",
        ] {
            assert_eq!(
                parse_reset_time(bad, now),
                None,
                "date-bearing string must not fall back to time-only today/tomorrow: {bad:?}"
            );
        }

        // End-to-end Claude /usage screen parse across year boundary
        let screen = "\
   Settings  Status   Config   Usage   Stats
   Current week (all models)
   ██                         9% used
   Resets Jan 2, 2027, 11pm (Asia/Taipei)
   Current week (Fable)
   ███                        14% used
   Resets Jan 2, 2027, 11pm (Asia/Taipei)
";
        let parsed = parse_claude_usage(screen, now).expect("parsed claude cross-year usage");
        assert_eq!(parsed.weekly_remaining_pct, Some(91.0));
        assert_eq!(parsed.secondary_pool_remaining_pct, Some(86.0));
        assert_eq!(
            parsed.weekly_resets_at.as_deref(),
            Some("2027-01-02T15:00:00Z")
        );
    }

    #[test]
    fn compute_budget_report_at_uses_injected_now_for_utility_and_openrouter_windows() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "budget-clock-injection"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
plan_usd = 200
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // One utility+OpenRouter row inside [t0 - 24h, t0] and one stale row at t0 - 30h.
        // Both timestamps are far earlier than wall clock so ambient Utc::now() would drop both.
        conn.execute(
            "INSERT INTO llm_utility_usage
             (source, area, sub_kind, provider, model, via_openrouter,
              input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, cost_usd, ok, ref_id, created_at)
             VALUES
             ('utility', 'summarizer', '', 'openrouter', 'deepseek/deepseek-v4.1-flash-1214', 1,
              1000, 500, 0, 200, 0.0123, 1, 'ref-in-window', ?1),
             ('utility', 'summarizer', '', 'openrouter', 'deepseek/deepseek-v4.1-flash-1214', 1,
              9000, 0, 0, 1000, 0.5000, 1, 'ref-stale', ?2)",
            params![
                iso(t0 - ChronoDuration::hours(2)),
                iso(t0 - ChronoDuration::hours(30)),
            ],
        )
        .unwrap();

        // Pending usage refresh queued 10s before t0 must show as watching at t0 and expire by t0 + 2h.
        set_meta(&conn, &pending_refresh_key("claude"), &iso(t0 - ChronoDuration::seconds(10))).unwrap();

        let rep = compute_budget_report_at(&ws, &conn, t0).unwrap();
        assert_eq!(rep.generated_at, "2026-12-22T00:00:00Z");
        assert_eq!(rep.utility_usage.total_calls, 1);
        assert!((rep.utility_usage.total_cost_usd - 0.0123).abs() < 1e-4, "got {}", rep.utility_usage.total_cost_usd);
        assert_eq!(rep.openrouter_usage.total_24h_calls, 1);
        assert!((rep.openrouter_usage.total_24h_cost_usd - 0.0123).abs() < 1e-4, "got {}", rep.openrouter_usage.total_24h_cost_usd);
        let claude_t0 = rep.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert!(claude_t0.usage_probe.is_some(), "pending refresh should be active at injected t0");

        let rep_later = compute_budget_report_at(&ws, &conn, t0 + ChronoDuration::hours(48)).unwrap();
        assert_eq!(rep_later.generated_at, "2026-12-24T00:00:00Z");
        assert_eq!(rep_later.utility_usage.total_calls, 0);
        assert_eq!(rep_later.openrouter_usage.total_24h_calls, 0);
        let claude_later = rep_later.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        assert!(claude_later.usage_probe.is_none(), "pending refresh should expire by t0 + 48h");
    }

    #[test]
    fn test_parse_grok_usage_json() {
        let now = DateTime::parse_from_rfc3339("2027-01-01T03:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let raw = r#"{
          "status": "ok",
          "plan": "Ultra",
          "period": "weekly",
          "usedPercent": 12.345,
          "resetsAt": "2027-01-07T22:54:42Z",
          "payAsYouGo": { "mode": "unlimited", "usedCents": 0 },
          "partialFailure": null
        }"#;
        let parsed = parse_grok_usage_json(raw, now).expect("should parse ok grok usage");
        assert_eq!(parsed.source, "grok_usage_json");
        assert_eq!(parsed.weekly_remaining_pct, Some(87.66));
        assert_eq!(parsed.weekly_resets_at.as_deref(), Some("2027-01-07T22:54:42Z"));
        assert!(!parsed.exhausted);
        assert!(parsed.paid.is_none());

        let exhausted = r#"{"status":"ok","usedPercent":99.6,"resetsAt":"2027-01-07T22:54:42Z"}"#;
        let p_ex = parse_grok_usage_json(exhausted, now).unwrap();
        assert_eq!(p_ex.weekly_remaining_pct, Some(0.4));
        assert!(p_ex.exhausted);

        let err_json = r#"{"status":"error","usedPercent":0.0}"#;
        assert!(parse_grok_usage_json(err_json, now).is_none());
    }

    #[test]
    fn test_tail_grok_usage_json_and_active_session_metrics() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let grok_home = tmp.path().join("grok-home");
        let sid = "11111111-2222-3333-4444-555555555555";
        let peer_main = repo.join("peerswarm.state/peers/grok/main");
        std::fs::create_dir_all(&peer_main).unwrap();

        let toml = format!(
            r#"
[project]
name = "testproj"
master = "grok"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "gemini-helium"
effort = "xhigh"
plan_usd = 200
env = {{ GROK_HOME = "{}" }}
"#,
            grok_home.display()
        );
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(repo.clone()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "UPDATE peers SET session_id = ?1 WHERE id = 'grok'",
            params![sid],
        )
        .unwrap();

        let sdir = grok_home.join("agent-host/sessions").join(sid);
        std::fs::create_dir_all(&sdir).unwrap();
        let created_ms = 1798772658582i64;
        std::fs::write(
            sdir.join("meta.json"),
            serde_json::json!({
                "schemaVersion": 1,
                "sessionId": sid,
                "createdAtMs": created_ms,
                "updatedAtMs": created_ms + 5000,
                "workspacePaths": [peer_main.display().to_string()],
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(sdir.join("grok-session-model"), "gemini-helium\n").unwrap();
        std::fs::write(sdir.join("session.sqlite"), vec![0u8; 4096]).unwrap();
        std::fs::write(sdir.join("session.sqlite-wal"), vec![0u8; 1024]).unwrap();
        std::fs::write(
            sdir.join("usage.json"),
            serde_json::json!({
                "sessionId": sid,
                "updatedAt": "2027-01-01T03:04:23Z",
                "session": { "totalTokens": 107382 },
                "turns": [{
                    "turnNumber": 1,
                    "endedAt": "2027-01-01T03:04:23Z",
                    "modelUsage": {
                        "gemini-helium": {
                            "inputTokens": 105828,
                            "outputTokens": 1554,
                            "cachedReadTokens": 75136,
                            "cacheCreationTokens": 0,
                            "reasoningTokens": 538,
                            "totalTokens": 107382
                        }
                    }
                }]
            })
            .to_string(),
        )
        .unwrap();

        let (n1, toks1) =
            tail_grok_usage_json(&conn, "grok", "default", sid, &sdir.join("usage.json"), false)
                .unwrap();
        assert_eq!(n1, 1);
        assert_eq!(toks1, 107382);
        let (inp, cr, out, think): (i64, i64, i64, i64) = conn
            .query_row(
                "SELECT input_tokens, cache_read_tokens, output_tokens, thinking_tokens FROM token_deltas WHERE peer_id = 'grok'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((inp, cr, out, think), (30692, 75136, 1554, 538));

        // Idempotent re-tail of same turnNumber produces 0 new deltas
        let (n2, toks2) =
            tail_grok_usage_json(&conn, "grok", "default", sid, &sdir.join("usage.json"), false)
                .unwrap();
        assert_eq!((n2, toks2), (0, 0));

        // Active coordinator session metrics sum session.sqlite + WAL and read createdAtMs
        let now = DateTime::parse_from_rfc3339("2027-01-01T04:04:23Z")
            .unwrap()
            .with_timezone(&Utc);
        let metrics =
            inspect_active_coordinator_session_in(tmp.path(), &ws, &conn, "grok", now).unwrap();
        assert_eq!(metrics.size_bytes, 5120);
        assert!(metrics.started_at.is_some());
        assert!(metrics.age_secs.unwrap_or(0) >= 3500);
    }

    #[test]
    fn test_sync_grok_pane_subagents() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let pane = "\
  dev ~/Developer/cuteafd                             35k / 300k │ [Dashboard]
     ◆ Subagent running: “Run sleep …” · Sleep 5 seconds… (Gemini Helium High)
   ⠧ Waiting for subagent… 4.9s                              15s ⇣35.4k [stop]
   ▾ Subagents 1
   ⁙ Subagent Run sleep 5 and reply                      Gemini Helium High 4s
  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰────────────────────────────────── Gemini Helium (high) · always-approve ─╯
  Shift+Tab:mode  │  Ctrl+c:cancel  │  Ctrl+x:shortcuts              [unified]
";
        sync_grok_pane_subagents(&conn, "grok", pane).unwrap();
        let (name, model, status): (String, String, String) = conn
            .query_row(
                "SELECT name, model, status FROM subagents WHERE peer_id = 'grok'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(name, "Run sleep 5 and reply");
        assert_eq!(model, "Gemini Helium High");
        assert_eq!(status, "running");

        // Also parse 80-col single-space truncated live subagent row (`30m02s` elapsed).
        let truncated_pane = "\
   ▾ Subagents 1
   ⋅ Subagent Fix #6133 addendum BLOCKER 3 + … Gemini Helium Extra High 30m02s
  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰───────────────────────────────── Gemini Helium (xhigh) · always-approve ─╯
  Shift+Tab:mode  │  Ctrl+x:shortcuts                                [unified]
";
        sync_grok_pane_subagents(&conn, "grok", truncated_pane).unwrap();
        let (t_name, t_model): (String, String) = conn
            .query_row(
                "SELECT name, model FROM subagents WHERE peer_id = 'grok' AND name LIKE 'Fix #6133%'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(t_name, "Fix #6133 addendum BLOCKER 3 + …");
        assert_eq!(t_model, "Gemini Helium Extra High");
    }

    #[cfg(unix)]
    #[test]
    fn test_cursor_canonicalization_dedups_symlinks_across_all_clis() {
        use std::io::Write;
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let real_home = tmp.path().join("real-home");
        let overlay = tmp.path().join("agy2-home");
        let noop = |s: &str| s.to_string();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let ts = now_iso();

        // Real dirs & files for all 4 CLIs
        let claude_dir = real_home.join(".claude/projects/-repo");
        let codex_dir = real_home.join(".codex/sessions/2027/01/01");
        let agy_dir = real_home.join(".gemini/antigravity-cli-birdwhiz/brain/conv-1/.system_generated/logs");
        let grok_dir = real_home.join(".grok/agent-host/sessions/sess-1");
        for d in [&claude_dir, &codex_dir, &agy_dir, &grok_dir] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::create_dir_all(overlay.join(".gemini")).unwrap();
        symlink(real_home.join(".claude"), overlay.join(".claude")).unwrap();
        symlink(real_home.join(".codex"), overlay.join(".codex")).unwrap();
        symlink(real_home.join(".grok"), overlay.join(".grok")).unwrap();
        symlink(
            real_home.join(".gemini/antigravity-cli-birdwhiz"),
            overlay.join(".gemini/antigravity-cli"),
        )
        .unwrap();

        let claude_real = claude_dir.join("c1.jsonl");
        let claude_sym = overlay.join(".claude/projects/-repo/c1.jsonl");
        let claude_l1 = format!(
            "{{\"timestamp\":\"{ts}\",\"message\":{{\"id\":\"m1\",\"stop_reason\":\"end_turn\",\"model\":\"claude-opus-5-6\",\"usage\":{{\"input_tokens\":100,\"cache_read_input_tokens\":200,\"cache_creation_input_tokens\":50,\"output_tokens\":25}}}}}}\n"
        );
        std::fs::write(&claude_real, &claude_l1).unwrap();

        let codex_real = codex_dir.join("rollout-2027-01-01T00-00-00-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.jsonl");
        let codex_sym = overlay.join(".codex/sessions/2027/01/01/rollout-2027-01-01T00-00-00-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.jsonl");
        let codex_l1 = format!(
            "{{\"timestamp\":\"{ts}\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"total_tokens\":500}},\"last_token_usage\":{{\"input_tokens\":300,\"cached_input_tokens\":100,\"output_tokens\":200}}}}}}}}\n"
        );
        std::fs::write(&codex_real, &codex_l1).unwrap();

        let agy_real = agy_dir.join("transcript.jsonl");
        let agy_sym = overlay.join(".gemini/antigravity-cli/brain/conv-1/.system_generated/logs/transcript.jsonl");
        let agy_l1 = format!(
            "{{\"created_at\":\"{ts}\",\"model\":\"gemini-4-neon-xhigh\",\"input_tokens\":400,\"cache_read_tokens\":100,\"output_tokens\":50}}\n"
        );
        std::fs::write(&agy_real, &agy_l1).unwrap();

        let grok_real = grok_dir.join("usage.json");
        let grok_sym = overlay.join(".grok/agent-host/sessions/sess-1/usage.json");
        let write_grok = |turns: serde_json::Value, total: i64| {
            std::fs::write(
                &grok_real,
                serde_json::json!({
                    "sessionId": "sess-1",
                    "updatedAt": ts,
                    "session": { "totalTokens": total },
                    "turns": turns,
                })
                .to_string(),
            )
            .unwrap();
        };
        write_grok(
            serde_json::json!([{
                "turnNumber": 1,
                "endedAt": ts,
                "modelUsage": {
                    "gemini-helium": {
                        "inputTokens": 200,
                        "cachedReadTokens": 50,
                        "cacheCreationTokens": 0,
                        "outputTokens": 40,
                        "reasoningTokens": 10
                    }
                }
            }]),
            240,
        );

        // First pass via real paths
        assert_eq!(tail_claude_jsonl(&conn, "claude", "tpurtell", &claude_real, false, &noop).unwrap(), (1, 375));
        assert_eq!(tail_codex_jsonl(&conn, "codex", "default", &codex_real, &noop).unwrap().0, 1);
        assert_eq!(tail_agy_jsonl(&conn, "agy", "birdwhiz", &agy_real, false, &noop).unwrap(), (1, 550));
        assert_eq!(tail_grok_usage_json(&conn, "grok", "default", "sess-1", &grok_real, false).unwrap(), (1, 240));

        // Second pass via symlink paths must record 0 new deltas and keep exactly 4 canonical rows
        assert_eq!(tail_claude_jsonl(&conn, "claude", "vimoin", &claude_sym, false, &noop).unwrap(), (0, 0));
        assert_eq!(tail_codex_jsonl(&conn, "codex", "default", &codex_sym, &noop).unwrap().0, 0);
        assert_eq!(tail_agy_jsonl(&conn, "agy", "tpurtell", &agy_sym, false, &noop).unwrap(), (0, 0));
        assert_eq!(tail_grok_usage_json(&conn, "grok", "default", "sess-1", &grok_sym, false).unwrap(), (0, 0));

        let cur_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM token_cursors", [], |r| r.get(0)).unwrap();
        let delta_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM token_deltas", [], |r| r.get(0)).unwrap();
        assert_eq!((cur_cnt, delta_cnt), (4, 4));

        // Append one new event per file and tail via symlink paths -> only 1 new delta each, still 4 canonical cursors
        let mut fc = std::fs::OpenOptions::new().append(true).open(&claude_real).unwrap();
        write!(
            fc,
            "{{\"timestamp\":\"{ts}\",\"message\":{{\"id\":\"m2\",\"stop_reason\":\"end_turn\",\"model\":\"claude-opus-5-6\",\"usage\":{{\"input_tokens\":10,\"cache_read_input_tokens\":20,\"cache_creation_input_tokens\":0,\"output_tokens\":5}}}}}}\n"
        ).unwrap();
        let mut fx = std::fs::OpenOptions::new().append(true).open(&codex_real).unwrap();
        write!(
            fx,
            "{{\"timestamp\":\"{ts}\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"total_tokens\":600}},\"last_token_usage\":{{\"input_tokens\":80,\"cached_input_tokens\":20,\"output_tokens\":20}}}}}}}}\n"
        ).unwrap();
        let mut fa = std::fs::OpenOptions::new().append(true).open(&agy_real).unwrap();
        write!(
            fa,
            "{{\"created_at\":\"{ts}\",\"model\":\"gemini-4-neon-xhigh\",\"input_tokens\":40,\"cache_read_tokens\":10,\"output_tokens\":5}}\n"
        ).unwrap();
        write_grok(
            serde_json::json!([
                {"turnNumber": 1, "endedAt": ts, "modelUsage": {"gemini-helium": {"inputTokens": 200, "cachedReadTokens": 50, "cacheCreationTokens": 0, "outputTokens": 40, "reasoningTokens": 10}}},
                {"turnNumber": 2, "endedAt": ts, "modelUsage": {"gemini-helium": {"inputTokens": 50, "cachedReadTokens": 10, "cacheCreationTokens": 0, "outputTokens": 10, "reasoningTokens": 2}}}
            ]),
            300,
        );

        assert_eq!(tail_claude_jsonl(&conn, "claude", "vimoin", &claude_sym, false, &noop).unwrap(), (1, 35));
        assert_eq!(tail_codex_jsonl(&conn, "codex", "default", &codex_sym, &noop).unwrap().0, 1);
        assert_eq!(tail_agy_jsonl(&conn, "agy", "tpurtell", &agy_sym, false, &noop).unwrap(), (1, 55));
        assert_eq!(tail_grok_usage_json(&conn, "grok", "default", "sess-1", &grok_sym, false).unwrap(), (1, 60));

        let paths: Vec<String> = {
            let mut stmt = conn.prepare("SELECT file_path FROM token_cursors ORDER BY file_path").unwrap();
            stmt.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
        };
        assert_eq!(paths.len(), 4);
        assert!(paths.iter().all(|p| !p.contains("agy2-home")), "unexpected symlink cursor path: {paths:?}");
        let delta_cnt2: i64 = conn.query_row("SELECT COUNT(*) FROM token_deltas", [], |r| r.get(0)).unwrap();
        assert_eq!(delta_cnt2, 8);
    }

    #[cfg(unix)]
    #[test]
    fn test_legacy_non_canonical_cursor_prevents_reingest_from_byte_zero() {
        use std::io::Write;
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let real_home = tmp.path().join("home");
        let overlay = real_home.join(".gemini/agy2-home");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(overlay.join(".gemini")).unwrap();
        let peer_main = repo.join("peerswarm.state/peers/claude/main");
        std::fs::create_dir_all(&peer_main).unwrap();

        let claude_proj = real_home.join(".claude/projects").join(encode_claude_project_dir(&repo));
        std::fs::create_dir_all(&claude_proj).unwrap();
        symlink(real_home.join(".claude"), overlay.join(".claude")).unwrap();

        let ts = now_iso();
        let c_real = claude_proj.join("legacy.jsonl");
        let c_sym = overlay.join(".claude/projects").join(encode_claude_project_dir(&repo)).join("legacy.jsonl");
        let line1 = format!(
            "{{\"timestamp\":\"{ts}\",\"message\":{{\"id\":\"m1\",\"stop_reason\":\"end_turn\",\"model\":\"claude-opus-5-6\",\"usage\":{{\"input_tokens\":1000,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0,\"output_tokens\":100}}}}}}\n"
        );
        std::fs::write(&c_real, &line1).unwrap();

        let toml = "[project]\nname = \"t\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n";
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        // Seed ONLY a legacy symlink cursor row pointing at the end of line1.
        conn.execute(
            "INSERT INTO token_cursors (file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at)
             VALUES (?1, 'claude', 'default', 'claude', ?2, 1100, ?3)",
            params![c_sym.display().to_string(), line1.len() as i64, ts],
        )
        .unwrap();

        // Direct tail via symlink path must not re-ingest line1.
        let noop = |s: &str| s.to_string();
        assert_eq!(tail_claude_jsonl(&conn, "claude", "default", &c_sym, false, &noop).unwrap(), (0, 0));

        // sync_token_usage_with_home migrates the legacy row via one-time meta-guarded dedup and sets meta = "1".
        let s1 = sync_token_usage_with_home(&ws, &conn, &real_home).unwrap();
        assert_eq!((s1.deltas_recorded, s1.total_new_tokens), (0, 0));
        assert_eq!(get_meta(&conn, TOKEN_CURSORS_CANON_META_KEY).as_deref(), Some("1"));
        let stored_path: String = conn.query_row("SELECT file_path FROM token_cursors", [], |r| r.get(0)).unwrap();
        assert_eq!(stored_path, std::fs::canonicalize(&c_real).unwrap().display().to_string());

        // Appending line2 only records line2 (not line1).
        let mut f = std::fs::OpenOptions::new().append(true).open(&c_real).unwrap();
        write!(
            f,
            "{{\"timestamp\":\"{ts}\",\"message\":{{\"id\":\"m2\",\"stop_reason\":\"end_turn\",\"model\":\"claude-opus-5-6\",\"usage\":{{\"input_tokens\":50,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0,\"output_tokens\":10}}}}}}\n"
        ).unwrap();
        let s2 = sync_token_usage_with_home(&ws, &conn, &real_home).unwrap();
        assert_eq!((s2.deltas_recorded, s2.total_new_tokens), (1, 60));
    }

    #[cfg(unix)]
    #[test]
    fn test_agy2_home_resolution_avoids_misattribution_and_double_ingest() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let login_home = tmp.path().join("login-home");
        let nested_overlay = login_home.join(".gemini/agy2-home");
        let sibling_overlay = tmp.path().join("agy2-sibling");
        let isolated_home = tmp.path().join("isolated-home");

        let prof_tp = login_home.join(".gemini/antigravity-cli");
        let prof_bw = login_home.join(".gemini/antigravity-cli-birdwhiz");
        let peer_main = repo.join("peerswarm.state/peers/agy/main");
        for d in [&repo, &peer_main, &prof_tp.join("cache"), &prof_bw.join("cache"), &isolated_home] {
            std::fs::create_dir_all(d).unwrap();
        }
        for ov in [&nested_overlay, &sibling_overlay] {
            std::fs::create_dir_all(ov.join(".gemini")).unwrap();
            symlink(&prof_bw, ov.join(".gemini/antigravity-cli")).unwrap();
            symlink(&prof_bw, ov.join(".gemini/antigravity-cli-birdwhiz")).unwrap();
        }

        // Both nested and sibling overlay homes resolve to login_home; isolated home stays untouched.
        assert_eq!(
            resolve_usage_home_with_passwd(&nested_overlay, Some(&login_home)),
            login_home
        );
        assert_eq!(
            resolve_usage_home_with_passwd(&sibling_overlay, Some(&login_home)),
            login_home
        );
        assert_eq!(
            resolve_usage_home_with_passwd(&isolated_home, Some(&login_home)),
            isolated_home
        );
        assert_eq!(
            resolve_usage_home_with_passwd(&nested_overlay, None),
            nested_overlay
        );

        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-xhigh\"\n\n[[peers.agy.accounts]]\nid = \"tpurtell\"\nplan_usd = 200\nexecutable = \"agy\"\nprofile_dir = \"~/.gemini/antigravity-cli\"\n\n[[peers.agy.accounts]]\nid = \"birdwhiz\"\nplan_usd = 200\nexecutable = \"agy2\"\nprofile_dir = \"~/.gemini/antigravity-cli-birdwhiz\"\n";
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let ts = now_iso();
        let t_tp = agy_transcript_path_in(&prof_tp, "conv-tp");
        let t_bw = agy_transcript_path_in(&prof_bw, "conv-bw");
        std::fs::create_dir_all(t_tp.parent().unwrap()).unwrap();
        std::fs::create_dir_all(t_bw.parent().unwrap()).unwrap();
        std::fs::write(
            &t_tp,
            format!("{{\"cwd\":\"{}\",\"created_at\":\"{ts}\",\"model\":\"gemini-4-neon-xhigh\",\"input_tokens\":100,\"cache_read_tokens\":0,\"output_tokens\":20}}\n", ws.repo_root.display()),
        ).unwrap();
        std::fs::write(
            &t_bw,
            format!("{{\"cwd\":\"{}\",\"created_at\":\"{ts}\",\"model\":\"gemini-4-neon-xhigh\",\"input_tokens\":300,\"cache_read_tokens\":0,\"output_tokens\":40}}\n", ws.repo_root.display()),
        ).unwrap();
        std::fs::write(
            prof_tp.join("cache/last_conversations.json"),
            serde_json::json!({ peer_main.display().to_string(): "conv-tp" }).to_string(),
        ).unwrap();
        std::fs::write(
            prof_bw.join("cache/last_conversations.json"),
            serde_json::json!({ peer_main.display().to_string(): "conv-bw" }).to_string(),
        ).unwrap();

        // Even with tpurtell active while launched under agy2-home, birdwhiz stays attributed to birdwhiz.
        conn.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = 'tpurtell' THEN 1 ELSE 0 END WHERE peer_id = 'agy'",
            [],
        ).unwrap();
        let effective_home = resolve_usage_home_with_passwd(&nested_overlay, Some(&login_home));
        let st1 = sync_token_usage_with_home(&ws, &conn, &effective_home).unwrap();
        assert_eq!((st1.deltas_recorded, st1.total_new_tokens), (2, 460));

        let rows: Vec<(String, String, i64)> = {
            let mut stmt = conn.prepare("SELECT session_id, account_id, input_tokens + output_tokens FROM token_deltas ORDER BY session_id").unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().map(|r| r.unwrap()).collect()
        };
        assert_eq!(
            rows,
            vec![
                ("conv-bw".to_string(), "birdwhiz".to_string(), 340),
                ("conv-tp".to_string(), "tpurtell".to_string(), 120),
            ]
        );

        let st2 = sync_token_usage_with_home(&ws, &conn, &effective_home).unwrap();
        assert_eq!((st2.deltas_recorded, st2.total_new_tokens), (0, 0));
        let cur_paths: Vec<String> = {
            let mut stmt = conn.prepare("SELECT file_path FROM token_cursors ORDER BY file_path").unwrap();
            stmt.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
        };
        assert_eq!(cur_paths.len(), 2);
        assert!(cur_paths.iter().all(|p| !p.contains("agy2-home")));
    }

    #[cfg(unix)]
    #[test]
    fn test_dedup_token_cursors_merges_max_and_is_idempotent() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let real_home = tmp.path().join("home");
        let overlay = tmp.path().join("agy2-home");
        let bw_dir = real_home.join(".gemini/antigravity-cli-birdwhiz");
        let cl_dir = real_home.join(".claude/projects/-repo");
        std::fs::create_dir_all(&bw_dir).unwrap();
        std::fs::create_dir_all(&cl_dir).unwrap();
        std::fs::create_dir_all(overlay.join(".gemini")).unwrap();
        symlink(&bw_dir, overlay.join(".gemini/antigravity-cli")).unwrap();
        symlink(real_home.join(".claude"), overlay.join(".claude")).unwrap();

        let f1_real = bw_dir.join("t1.jsonl");
        let f1_sym = overlay.join(".gemini/antigravity-cli/t1.jsonl");
        let f2_real = cl_dir.join("t2.jsonl");
        let f2_sym = overlay.join(".claude/projects/-repo/t2.jsonl");
        let f3_sym_only = overlay.join(".claude/projects/-repo/t3.jsonl");
        std::fs::write(&f1_real, "a").unwrap();
        std::fs::write(&f2_real, "b").unwrap();
        std::fs::write(cl_dir.join("t3.jsonl"), "c").unwrap();
        // Deleted leaf under existing symlinked parent dir
        let f4_real = cl_dir.join("deleted.jsonl");
        let f4_sym = overlay.join(".claude/projects/-repo/deleted.jsonl");

        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let insert = |p: &Path, peer: &str, acc: &str, cli: &str, off: i64, tot: i64, upd: &str| {
            conn.execute(
                "INSERT INTO token_cursors (file_path, peer_id, account_id, cli, byte_offset, last_total_tokens, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![p.display().to_string(), peer, acc, cli, off, tot, upd],
            )
            .unwrap();
        };
        // Canonical account 'birdwhiz' wins over symlink 'tpurtell', while max offset/total/updated win.
        insert(&f1_real, "agy", "birdwhiz", "agy", 100, 500, "2027-01-01T01:00:00Z");
        insert(&f1_sym, "agy", "tpurtell", "agy", 250, 900, "2027-01-01T02:00:00Z");
        insert(&f2_real, "claude", "tpurtell", "claude", 800, 4000, "2027-01-01T03:00:00Z");
        insert(&f2_sym, "claude", "vimoin", "claude", 300, 1200, "2027-01-01T02:00:00Z");
        insert(&f3_sym_only, "claude", "vimoin", "claude", 77, 333, "2027-01-01T00:00:00Z");
        insert(&f4_real, "claude", "tpurtell", "claude", 500, 2500, "2026-12-20T00:00:00Z");
        insert(&f4_sym, "claude", "vimoin", "claude", 600, 2900, "2026-12-21T00:00:00Z");

        let stats1 = dedup_token_cursors(&conn).unwrap();
        assert_eq!(stats1.merged_groups, 3);
        assert_eq!(stats1.rewritten_rows, 1);
        assert_eq!(stats1.deleted_rows, 4);

        let rows: Vec<(String, String, i64, i64, String)> = {
            let mut stmt = conn.prepare(
                "SELECT file_path, account_id, byte_offset, last_total_tokens, updated_at FROM token_cursors ORDER BY file_path"
            ).unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).unwrap().map(|r| r.unwrap()).collect()
        };
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|(p, ..)| !p.contains("agy2-home")));
        let f1_row = rows.iter().find(|(p, ..)| p.ends_with("t1.jsonl")).unwrap();
        assert_eq!((f1_row.1.as_str(), f1_row.2, f1_row.3, f1_row.4.as_str()), ("birdwhiz", 250, 900, "2027-01-01T02:00:00Z"));
        let f4_row = rows.iter().find(|(p, ..)| p.ends_with("deleted.jsonl")).unwrap();
        assert_eq!((f4_row.1.as_str(), f4_row.2, f4_row.3, f4_row.4.as_str()), ("tpurtell", 600, 2900, "2026-12-21T00:00:00Z"));

        // Second pass is strictly idempotent
        let stats2 = dedup_token_cursors(&conn).unwrap();
        assert_eq!(stats2, TokenCursorDedupStats::default());
    }

    #[test]
    fn test_dedup_token_deltas_preserves_rollup_and_prefers_specific_model_and_owner() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();

        let ins = |peer: &str, acc: &str, model: &str, sid: &str, sub: i64, inp: i64, cr: i64, cw: i64, out: i64, th: i64, ts: &str| {
            conn.execute(
                "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![peer, acc, model, sid, sub, inp, cr, cw, out, th, ts],
            )
            .unwrap();
        };

        // Claude dup across accounts
        ins("claude", "tpurtell", "claude-opus-5-6", "cs1", 0, 100, 200, 50, 25, 0, "2027-01-01T01:00:01Z");
        ins("claude", "vimoin", "claude-opus-5-6", "cs1", 0, 100, 200, 50, 25, 0, "2027-01-01T01:00:01Z");
        // Codex dup where earlier row has generic 'codex' model and different is_subagent
        ins("codex", "default", "codex", "xs1", 1, 300, 100, 0, 50, 5, "2027-01-01T01:00:02Z");
        ins("codex", "default", "gpt-6.3-astra", "xs1", 0, 300, 100, 0, 50, 5, "2027-01-01T01:00:02Z");
        // Agy dup where earlier row was misattributed to tpurtell; owner map prefers birdwhiz
        ins("agy", "tpurtell", "gemini-4-neon-xhigh", "as1", 0, 400, 100, 0, 60, 0, "2027-01-01T01:00:03Z");
        ins("agy", "birdwhiz", "gemini-4-neon-xhigh", "as1", 0, 400, 100, 0, 60, 0, "2027-01-01T01:00:03Z");
        // Agy surviving row misattributed to tpurtell (no birdwhiz duplicate) -> reattributed
        ins("agy", "tpurtell", "gemini-4-neon-xhigh", "as1", 0, 500, 0, 0, 20, 0, "2027-01-01T01:00:04Z");
        // Grok dup + distinct turn + empty session_id rows (must be kept)
        ins("grok", "default", "gemini-helium", "gs1", 0, 80, 20, 0, 10, 4, "2027-01-01T01:00:05Z");
        ins("grok", "default", "gemini-helium", "gs1", 0, 80, 20, 0, 10, 4, "2027-01-01T01:00:05Z");
        ins("claude", "tpurtell", "claude-opus-5-6", "", 0, 10, 0, 0, 5, 0, "2027-01-01T01:00:06Z");
        ins("claude", "tpurtell", "claude-opus-5-6", "", 0, 10, 0, 0, 5, 0, "2027-01-01T01:00:06Z");

        let mut owners = std::collections::HashMap::new();
        owners.insert("as1".to_string(), "birdwhiz".to_string());

        let dry = dedup_token_deltas(&conn, &owners, true).unwrap();
        assert_eq!(
            dry,
            TokenDeltaDedupStats {
                total_before: 11,
                duplicate_rows: 4,
                total_after: 7,
                agy_reattributed_rows: 1,
            }
        );
        let unchanged: i64 = conn.query_row("SELECT COUNT(*) FROM token_deltas", [], |r| r.get(0)).unwrap();
        assert_eq!(unchanged, 11);

        let applied = dedup_token_deltas(&conn, &owners, false).unwrap();
        assert_eq!(applied, dry);

        let kept: Vec<(String, String, String, String)> = {
            let mut stmt = conn.prepare("SELECT peer_id, account_id, model, session_id FROM token_deltas ORDER BY peer_id, session_id, input_tokens").unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).unwrap().map(|r| r.unwrap()).collect()
        };
        assert_eq!(
            kept,
            vec![
                ("agy".to_string(), "birdwhiz".to_string(), "gemini-4-neon-xhigh".to_string(), "as1".to_string()),
                ("agy".to_string(), "birdwhiz".to_string(), "gemini-4-neon-xhigh".to_string(), "as1".to_string()),
                ("claude".to_string(), "tpurtell".to_string(), "claude-opus-5-6".to_string(), "".to_string()),
                ("claude".to_string(), "tpurtell".to_string(), "claude-opus-5-6".to_string(), "".to_string()),
                ("claude".to_string(), "tpurtell".to_string(), "claude-opus-5-6".to_string(), "cs1".to_string()),
                ("codex".to_string(), "default".to_string(), "gpt-6.3-astra".to_string(), "xs1".to_string()),
                ("grok".to_string(), "default".to_string(), "gemini-helium".to_string(), "gs1".to_string()),
            ]
        );

        // Verify token_rollup_hourly matches raw token_deltas with zero drift
        let drift: i64 = conn.query_row(
            "SELECT
                (SELECT COUNT(*) FROM (
                    SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent,
                           SUM(input_tokens), SUM(cache_read_tokens), SUM(cache_write_tokens), SUM(output_tokens), COUNT(*)
                    FROM token_deltas GROUP BY 1,2,3,4,5
                    EXCEPT
                    SELECT peer_id, account_id, hour, model, is_subagent,
                           input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, row_count
                    FROM token_rollup_hourly
                )) +
                (SELECT COUNT(*) FROM (
                    SELECT peer_id, account_id, hour, model, is_subagent,
                           input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, row_count
                    FROM token_rollup_hourly
                    EXCEPT
                    SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent,
                           SUM(input_tokens), SUM(cache_read_tokens), SUM(cache_write_tokens), SUM(output_tokens), COUNT(*)
                    FROM token_deltas GROUP BY 1,2,3,4,5
                ))",
            [],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(drift, 0);

        let again = dedup_token_deltas(&conn, &owners, false).unwrap();
        assert_eq!(again.duplicate_rows, 0);
        assert_eq!(again.agy_reattributed_rows, 0);
    }

    #[test]
    fn test_sync_grok_pane_subagents_prefix_dedup() {
        let dir = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&dir.path().join("test.db")).unwrap();

        let pane_9m = "\
   ▾ Subagents 1
   ⁙ Subagent Draft #1769 OnlineStepDriver wir… Gemini Helium Extra High 9m59s
  Shift+Tab:mode  │  Ctrl+c:cancel  │  Ctrl+x:shortcuts              [unified]
";
        sync_grok_pane_subagents(&conn, "grok", pane_9m).unwrap();

        // Elapsed widens from `9m59s` -> `10m00s`, shortening the truncated title by 1 char.
        let pane_10m = "\
   ▾ Subagents 1
   ⁙ Subagent Draft #1769 OnlineStepDriver wi… Gemini Helium Extra High 10m00s
  Shift+Tab:mode  │  Ctrl+c:cancel  │  Ctrl+x:shortcuts              [unified]
";
        sync_grok_pane_subagents(&conn, "grok", pane_10m).unwrap();

        let running_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM subagents WHERE peer_id = 'grok' AND status = 'running'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let total_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM subagents WHERE peer_id = 'grok'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(running_count, 1, "must keep exactly 1 running subagent row");
        assert_eq!(total_count, 1, "must update existing row in place rather than inserting duplicate");
    }
}

