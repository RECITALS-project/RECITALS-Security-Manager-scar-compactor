use anyhow::Result;
use redis::{Commands, Connection};
use std::thread::sleep;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const HASH_TAG: &str = "{rw}"; // co-locate keys
lazy_static::lazy_static! {
    static ref HOST_ID: &'static str = {
        let val = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());
        Box::leak(val.into_boxed_str())
    };
}

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

struct RWKeys {
    wintent: String,
    wlock: String,
    readers: String,
}

fn keys_for(index: &str) -> RWKeys {
    let p = format!("idx:{HASH_TAG}:{}:{}", *HOST_ID, index);
    RWKeys {
        wintent: format!("{p}:wintent"),
        wlock: format!("{p}:wlock"),
        readers: format!("{p}:readers"),
    }
}

fn set_nx_px(
    conn: &mut Connection,
    key: &str,
    val: &str,
    px_ms: usize,
) -> redis::RedisResult<bool> {
    let res: Option<String> = redis::cmd("SET")
        .arg(key)
        .arg(val)
        .arg("NX")
        .arg("PX")
        .arg(px_ms)
        .query(conn)?;
    Ok(res.is_some())
}

pub enum LockOutcome {
    Acquired { token: String },
    Skipped,  // another writer already intent/locked
    Deferred, // readers didn't drain within max_wait
}

/// Try to acquire writer on a single index; otherwise skip/defer it.
pub fn writer_try_lock(
    conn: &mut Connection,
    index: &str,
    intent_ms: usize,     // e.g., 15_000
    write_ms: usize,      // e.g., >= expected compaction time
    max_wait: Duration,   // e.g., 5s
    poll_every: Duration, // e.g., 100ms
) -> redis::RedisResult<LockOutcome> {
    let k = keys_for(index);
    let token = Uuid::new_v4().to_string();

    // Phase 1: set writer intent (non-blocking)
    if !set_nx_px(conn, &k.wintent, &token, intent_ms)? {
        return Ok(LockOutcome::Skipped);
    }

    // Phase 2: wait for current readers to finish
    let start = std::time::Instant::now();
    loop {
        let now = now_epoch();
        let _: i64 = redis::cmd("ZREMRANGEBYSCORE")
            .arg(&k.readers)
            .arg(0)
            .arg(now)
            .query(conn)?;
        let remaining: i64 = conn.zcard(&k.readers)?;

        if remaining == 0 {
            // Phase 3: take writer lock
            if set_nx_px(conn, &k.wlock, &token, write_ms)? {
                let _: i64 = conn.del(&k.wintent)?; // optional cleanup
                return Ok(LockOutcome::Acquired { token });
            } else {
                let _: i64 = conn.del(&k.wintent)?;
                return Ok(LockOutcome::Skipped);
            }
        }

        if start.elapsed() >= max_wait {
            let _: i64 = conn.del(&k.wintent)?;
            return Ok(LockOutcome::Deferred);
        }

        sleep(poll_every);
    }
}

/// Best-effort unlock (checks token before deleting).
pub fn writer_unlock(conn: &mut Connection, index: &str, token: &str) -> Result<()> {
    let k = keys_for(index);
    // Optimistic check: only delete if the same token still holds the lock.
    // (Without Lua, use a small race-tolerant approach.)
    let cur: Option<String> = conn.get(&k.wlock)?;
    if cur.as_deref() == Some(token) {
        let _: i64 = conn.del(&k.wlock)?;
    }
    Ok(())
}
