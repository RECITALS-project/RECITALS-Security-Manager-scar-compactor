use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Sleep for the specified duration while checking for shutdown signals at regular intervals.
/// This allows for responsive shutdown even during long sleep periods.
///
/// # Arguments
/// * `duration` - The total duration to sleep
/// * `running` - AtomicBool flag to check for shutdown signals
/// * `check_interval` - How frequently to check the shutdown flag (default: 100ms)
pub async fn sleep_chunks(
    duration: Duration,
    running: &AtomicBool,
    check_interval: Option<Duration>,
) {
    let check_interval = check_interval.unwrap_or_else(|| Duration::from_millis(100));
    use std::time::SystemTime;
    let deadline = SystemTime::now() + duration;

    while running.load(Ordering::Relaxed) {
        let now = SystemTime::now();
        if now >= deadline {
            break;
        }
        let remaining = match deadline.duration_since(now) {
            Ok(dur) => dur,
            Err(_) => Duration::ZERO,
        };
        let sleep_time = remaining.min(check_interval);
        tokio::time::sleep(sleep_time).await;
    }
}
