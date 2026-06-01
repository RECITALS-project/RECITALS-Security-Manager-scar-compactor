use redis::Commands;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tracing::{debug, error};
use utoipa::ToSchema;

/// Information about a connected SCAR collector agent.
#[derive(Serialize, Deserialize, Clone, Debug, ToSchema)]
pub struct AgentInfo {
    pub agent_id: String,
    /// RFC3339 timestamp of the first observed packet from this agent.
    pub first_seen: String,
    /// RFC3339 timestamp of the most recent packet from this agent.
    pub last_seen: String,
    pub agent_version: String,
    pub data_format: String,
    pub timezone: String,
    pub locale: String,
    pub source_ip: String,
    pub source_port: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub total_bytes: u64,
    pub total_packets: u64,
    /// Bytes received in the current 1-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_bytes_1m: Option<u64>,
    /// Packets received in the current 1-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_packets_1m: Option<u64>,
    /// Bytes received in the last 5-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_bytes_5m: Option<u64>,
    /// Packets received in the last 5-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_packets_5m: Option<u64>,
    /// Bytes received in the last 30-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_bytes_30m: Option<u64>,
    /// Packets received in the last 30-minute window (absent when zero or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_packets_30m: Option<u64>,
}

impl AgentInfo {
    fn from_hash(agent_id: &str, map: &HashMap<String, String>) -> Option<Self> {
        if map.is_empty() {
            return None;
        }
        Some(Self {
            agent_id: agent_id.to_string(),
            first_seen: map.get("first_seen").cloned().unwrap_or_default(),
            last_seen: map.get("last_seen").cloned().unwrap_or_default(),
            agent_version: map.get("agent_version").cloned().unwrap_or_default(),
            data_format: map.get("data_format").cloned().unwrap_or_default(),
            timezone: map.get("timezone").cloned().unwrap_or_default(),
            locale: map.get("locale").cloned().unwrap_or_default(),
            source_ip: map.get("source_ip").cloned().unwrap_or_default(),
            source_port: map.get("source_port").cloned().unwrap_or_default(),
            hostname: map.get("hostname").cloned().unwrap_or_default(),
            os: map.get("os").cloned().unwrap_or_default(),
            arch: map.get("arch").cloned().unwrap_or_default(),
            total_bytes: map
                .get("total_bytes")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            total_packets: map
                .get("total_packets")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            throughput_bytes_1m: None,
            throughput_packets_1m: None,
            throughput_bytes_5m: None,
            throughput_packets_5m: None,
            throughput_bytes_30m: None,
            throughput_packets_30m: None,
        })
    }
}

/// Redis-backed registry of SCAR collector agents that have pushed data to this instance.
///
/// Key layout (all scoped to `host_id`):
/// - `agents:<host_id>`                        — Set of known agent IDs
/// - `agent:<host_id>:<agent_id>`              — Hash with agent metadata (TTL = agent_ttl)
/// - `agent_tp:<host_id>:<agent_id>:<minute>`  — Hash with per-minute throughput (TTL = agent_ttl)
pub struct AgentTracker {
    client: redis::Client,
    pub host_id: String,
    /// TTL in seconds applied to every agent key and throughput bucket.
    pub agent_ttl: u64,
}

impl AgentTracker {
    pub fn new(client: redis::Client, host_id: String, agent_ttl: u64) -> Self {
        Self {
            client,
            host_id,
            agent_ttl,
        }
    }

    fn registry_key(&self) -> String {
        format!("agents:{}", self.host_id)
    }

    fn agent_key(&self, agent_id: &str) -> String {
        format!("agent:{}:{}", self.host_id, agent_id)
    }

    fn throughput_key(&self, agent_id: &str) -> String {
        format!("agent_tp:{}:{}", self.host_id, agent_id)
    }

    fn last_seen_key(agent_id: &str) -> String {
        format!("agent_ls:{agent_id}")
    }

    fn current_minute_bucket() -> u64 {
        chrono::Utc::now().timestamp() as u64 / 60
    }

    /// Sum bytes and packets from the composite throughput hash for the last `minutes` minutes.
    /// Mirrors Python's `_sum_tp_window`.
    fn sum_tp_window(map: &HashMap<String, String>, minutes: u64) -> (u64, u64) {
        let now_minute = chrono::Utc::now().timestamp() as u64 / 60;
        let cutoff = now_minute.saturating_sub(minutes);
        let (mut total_bytes, mut total_pkts) = (0u64, 0u64);
        for (key, val) in map {
            if let Some(sep) = key.rfind('_') {
                let bucket_str = &key[..sep];
                let metric = &key[sep + 1..];
                if let Ok(bucket) = bucket_str.parse::<u64>() {
                    if bucket >= cutoff {
                        let v: u64 = val.parse().unwrap_or(0);
                        match metric {
                            "bytes" => total_bytes += v,
                            "pkts" => total_pkts += v,
                            _ => {}
                        }
                    }
                }
            }
        }
        (total_bytes, total_pkts)
    }

    /// Resolve data format from the `metago-format` header, falling back to `content-type`,
    /// then `"unknown"`.
    pub fn detect_format<'a>(format_header: Option<&'a str>, content_type_header: Option<&'a str>) -> String {
        format_header
            .filter(|s| !s.trim().is_empty())
            .or_else(|| content_type_header.filter(|s| !s.trim().is_empty()))
            .unwrap_or("unknown")
            .to_string()
    }

    /// Write agent metadata and throughput counters to Redis in a single pipeline round-trip.
    ///
    /// Intended to be called inside `tokio::task::spawn_blocking` — all I/O is synchronous.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_agent(
        &self,
        agent_id: &str,
        agent_version: &str,
        data_format: &str,
        timezone: &str,
        locale: &str,
        source_ip: &str,
        source_port: &str,
        hostname: &str,
        os: &str,
        arch: &str,
        data_len: usize,
    ) -> Result<(), redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        let now = chrono::Utc::now().to_rfc3339();
        let now_epoch = chrono::Utc::now().timestamp() as f64;
        let ls_key = Self::last_seen_key(agent_id);
        let agent_key = self.agent_key(agent_id);
        let registry_key = self.registry_key();
        let tp_key = self.throughput_key(agent_id);
        let now_minute = Self::current_minute_bucket();
        let ttl = self.agent_ttl as i64;
        let tp_ttl: i64 = 32 * 60;
        let data_len_i64 = data_len as i64;

        // Single pipeline — 14 commands, 1 network round-trip.
        let mut pipe = redis::pipe();
        pipe.sadd(&registry_key, agent_id)
            .ignore()
            // Preserve original first_seen — only set if the field does not already exist.
            .cmd("HSETNX")
            .arg(&agent_key)
            .arg("first_seen")
            .arg(&now)
            .ignore()
            // Overwrite mutable fields.
            .hset(&agent_key, "last_seen", &now)
            .ignore()
            .hset(&agent_key, "agent_version", agent_version)
            .ignore()
            .hset(&agent_key, "data_format", data_format)
            .ignore()
            .hset(&agent_key, "timezone", timezone)
            .ignore()
            .hset(&agent_key, "locale", locale)
            .ignore()
            .hset(&agent_key, "source_ip", source_ip)
            .ignore()
            .hset(&agent_key, "source_port", source_port)
            .ignore()
            .hset(&agent_key, "hostname", hostname)
            .ignore()
            .hset(&agent_key, "os", os)
            .ignore()
            .hset(&agent_key, "arch", arch)
            .ignore()
            // Accumulate counters.
            .hincr(&agent_key, "total_bytes", data_len_i64)
            .ignore()
            .hincr(&agent_key, "total_packets", 1i64)
            .ignore()
            .expire(&agent_key, ttl)
            .ignore()
            .set(&ls_key, now_epoch.to_string())
            .arg("EX")
            .arg(ttl)
            .ignore()
            // Per-minute throughput bucket (composite hash, TTL = 32 min).
            .hincr(&tp_key, format!("{now_minute}_bytes"), data_len_i64)
            .ignore()
            .hincr(&tp_key, format!("{now_minute}_pkts"), 1i64)
            .ignore()
            // NX: only set TTL on key creation — prevents indefinite accumulation of old
            // minute buckets caused by the TTL being reset on every write from active agents.
            .cmd("EXPIRE")
            .arg(&tp_key)
            .arg(tp_ttl)
            .arg("NX")
            .ignore();

        let _: Vec<redis::Value> = pipe.query(&mut conn)?;
        Ok(())
    }

    /// Return all known agents sorted by `last_seen` descending.
    ///
    /// Uses 3 pipelined round-trips regardless of agent count (up to 1000 agents per batch).
    pub fn list_agents(&self) -> Result<Vec<AgentInfo>, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        let agent_ids: Vec<String> = conn.smembers(self.registry_key())?;

        if agent_ids.is_empty() {
            return Ok(vec![]);
        }

        // Round 2: batch HGETALL for all agents.
        let mut pipe = redis::pipe();
        for id in &agent_ids {
            pipe.hgetall(self.agent_key(id));
        }
        let agent_maps: Vec<HashMap<String, String>> = pipe.query(&mut conn)?;

        // Round 3: batch HGETALL for throughput (composite hash, all windows).
        let mut tp_pipe = redis::pipe();
        for id in &agent_ids {
            tp_pipe.hgetall(self.throughput_key(id));
        }
        let tp_maps: Vec<HashMap<String, String>> = tp_pipe.query(&mut conn)?;

        let mut agents: Vec<AgentInfo> = agent_ids
            .iter()
            .zip(agent_maps.iter())
            .zip(tp_maps.iter())
            .filter_map(|((id, map), tp_map)| {
                let mut info = AgentInfo::from_hash(id, map)?;
                let (b1, p1) = Self::sum_tp_window(tp_map, 1);
                let (b5, p5) = Self::sum_tp_window(tp_map, 5);
                let (b30, p30) = Self::sum_tp_window(tp_map, 30);
                info.throughput_bytes_1m = (b1 > 0).then_some(b1);
                info.throughput_packets_1m = (p1 > 0).then_some(p1);
                info.throughput_bytes_5m = (b5 > 0).then_some(b5);
                info.throughput_packets_5m = (p5 > 0).then_some(p5);
                info.throughput_bytes_30m = (b30 > 0).then_some(b30);
                info.throughput_packets_30m = (p30 > 0).then_some(p30);
                Some(info)
            })
            .collect();

        // RFC3339 strings sort lexicographically identically to chronological order.
        agents.sort_by(|a, b| b.last_seen.cmp(&a.last_seen));

        Ok(agents)
    }

    /// Return a single agent by ID, or `None` if the key has expired.
    pub fn get_agent(&self, agent_id: &str) -> Result<Option<AgentInfo>, redis::RedisError> {
        let mut conn = self.client.get_connection()?;

        let mut pipe = redis::pipe();
        pipe.hgetall(self.agent_key(agent_id))
            .hgetall(self.throughput_key(agent_id));

        let (agent_map, tp_map): (HashMap<String, String>, HashMap<String, String>) =
            pipe.query(&mut conn)?;

        match AgentInfo::from_hash(agent_id, &agent_map) {
            None => Ok(None),
            Some(mut info) => {
                let (b1, p1) = Self::sum_tp_window(&tp_map, 1);
                let (b5, p5) = Self::sum_tp_window(&tp_map, 5);
                let (b30, p30) = Self::sum_tp_window(&tp_map, 30);
                info.throughput_bytes_1m = (b1 > 0).then_some(b1);
                info.throughput_packets_1m = (p1 > 0).then_some(p1);
                info.throughput_bytes_5m = (b5 > 0).then_some(b5);
                info.throughput_packets_5m = (p5 > 0).then_some(p5);
                info.throughput_bytes_30m = (b30 > 0).then_some(b30);
                info.throughput_packets_30m = (p30 > 0).then_some(p30);
                Ok(Some(info))
            }
        }
    }

    /// Delete throughput hash fields older than 32 minutes for all known agents.
    ///
    /// Companion to the EXPIRE NX fix in upsert_agent: once existing bloated keys cycle out
    /// (after their current TTL expires), new keys will never accumulate more than ~64 fields.
    /// This prune accelerates recovery for already-bloated keys.
    pub fn prune_tp_buckets(&self) -> Result<usize, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        let agent_ids: Vec<String> = conn.smembers(self.registry_key())?;
        if agent_ids.is_empty() {
            return Ok(0);
        }
        let now_minute = Self::current_minute_bucket();
        let cutoff = now_minute.saturating_sub(32);
        let mut total_pruned = 0usize;
        for agent_id in &agent_ids {
            let tp_key = self.throughput_key(agent_id);
            let fields: Vec<String> = conn.hkeys(&tp_key)?;
            let stale: Vec<String> = fields
                .into_iter()
                .filter(|f| {
                    f.rfind('_')
                        .and_then(|sep| f[..sep].parse::<u64>().ok())
                        .map_or(false, |bucket| bucket < cutoff)
                })
                .collect();
            if !stale.is_empty() {
                total_pruned += stale.len();
                let _: usize = conn.hdel(&tp_key, stale)?;
            }
        }
        Ok(total_pruned)
    }

    /// Remove registry entries whose backing hash has expired (TTL elapsed).
    ///
    /// Mirrors the pattern used by `node_presence` cleanup. Returns the number of stale entries
    /// removed.
    pub fn cleanup_stale_agents(&self) -> Result<usize, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        let registry_key = self.registry_key();
        let agent_ids: Vec<String> = conn.smembers(&registry_key)?;

        if agent_ids.is_empty() {
            return Ok(0);
        }

        // Pipelined EXISTS check.
        let mut pipe = redis::pipe();
        for id in &agent_ids {
            pipe.exists(self.agent_key(id));
        }
        let exists: Vec<i64> = pipe.query(&mut conn)?;

        let stale: Vec<&str> = agent_ids
            .iter()
            .zip(exists.iter())
            .filter_map(|(id, &alive)| if alive == 0 { Some(id.as_str()) } else { None })
            .collect();

        if !stale.is_empty() {
            let mut rm_pipe = redis::pipe();
            for id in &stale {
                rm_pipe.srem(&registry_key, id).ignore();
            }
            let _: Vec<redis::Value> = rm_pipe.query(&mut conn)?;
            debug!(
                "Agent cleanup: removed {} stale registry entries",
                stale.len()
            );
        }

        Ok(stale.len())
    }

    /// Spawn a background Tokio task that runs `cleanup_stale_agents` every `agent_ttl` seconds.
    ///
    /// The task exits cleanly when `running` is set to `false`.
    pub fn start_cleanup(self: Arc<Self>, running: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
        let interval_secs = self.agent_ttl;
        tokio::spawn(async move {
            let mut elapsed: u64 = 0;
            while running.load(Ordering::Relaxed) {
                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                elapsed += 1;
                if elapsed < interval_secs {
                    continue;
                }
                elapsed = 0;
                let tracker = Arc::clone(&self);
                match tokio::task::spawn_blocking(move || {
                    let evicted = tracker.cleanup_stale_agents()?;
                    let pruned = tracker.prune_tp_buckets()?;
                    Ok::<_, redis::RedisError>((evicted, pruned))
                })
                .await
                {
                    Ok(Ok((evicted, pruned))) => {
                        if evicted > 0 {
                            debug!("Agent cleanup: evicted {} stale entries", evicted);
                        }
                        if pruned > 0 {
                            debug!("Agent cleanup: pruned {} stale tp bucket fields", pruned);
                        }
                    }
                    Ok(Err(e)) => error!("Agent cleanup Redis error: {}", e),
                    Err(e) => error!("Agent cleanup task panicked: {}", e),
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_format_uses_format_header_first() {
        assert_eq!(
            AgentTracker::detect_format(Some("parquet"), Some("application/octet-stream")),
            "parquet"
        );
    }

    #[test]
    fn detect_format_falls_back_to_content_type() {
        assert_eq!(
            AgentTracker::detect_format(None, Some("application/json")),
            "application/json"
        );
    }

    #[test]
    fn detect_format_blank_format_header_falls_back() {
        assert_eq!(
            AgentTracker::detect_format(Some("  "), Some("application/json")),
            "application/json"
        );
    }

    #[test]
    fn detect_format_unknown_when_both_absent() {
        assert_eq!(AgentTracker::detect_format(None, None), "unknown");
    }
}
