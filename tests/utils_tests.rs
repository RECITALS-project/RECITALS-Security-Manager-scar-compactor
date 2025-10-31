use compactor::utils::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_sleep_chunks_full_duration() {
        let running = AtomicBool::new(true);
        let start = Instant::now();
        let duration = Duration::from_millis(200);
        
        sleep_chunks(duration, &running, Some(Duration::from_millis(50))).await;
        
        let elapsed = start.elapsed();
        // Allow some tolerance for timing precision
        assert!(elapsed >= Duration::from_millis(190));
        assert!(elapsed <= Duration::from_millis(250));
    }

    #[tokio::test]
    async fn test_sleep_chunks_early_termination() {
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        
        let start = Instant::now();
        let duration = Duration::from_millis(1000); // 1 second
        
        // Start the sleep in a task
        let sleep_task = tokio::spawn(async move {
            sleep_chunks(duration, &*running_clone, Some(Duration::from_millis(50))).await;
        });
        
        // After 100ms, set running to false
        tokio::time::sleep(Duration::from_millis(100)).await;
        running.store(false, Ordering::Relaxed);
        
        // Wait for the sleep task to complete
        sleep_task.await.unwrap();
        
        let elapsed = start.elapsed();
        // Should terminate early, well before the full 1 second
        assert!(elapsed < Duration::from_millis(200));
        assert!(elapsed >= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn test_sleep_chunks_zero_duration() {
        let running = AtomicBool::new(true);
        let start = Instant::now();
        
        sleep_chunks(Duration::ZERO, &running, None).await;
        
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_millis(10));
    }

    #[tokio::test]
    async fn test_sleep_chunks_default_check_interval() {
        let running = AtomicBool::new(true);
        let start = Instant::now();
        let duration = Duration::from_millis(150);
        
        sleep_chunks(duration, &running, None).await;
        
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(140));
        assert!(elapsed <= Duration::from_millis(200));
    }

    #[tokio::test]
    async fn test_sleep_chunks_already_stopped() {
        let running = AtomicBool::new(false);
        let start = Instant::now();
        let duration = Duration::from_millis(500);
        
        sleep_chunks(duration, &running, Some(Duration::from_millis(50))).await;
        
        let elapsed = start.elapsed();
        // Should return immediately
        assert!(elapsed < Duration::from_millis(10));
    }

    #[tokio::test]
    async fn test_sleep_chunks_custom_check_interval() {
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        
        let start = Instant::now();
        let duration = Duration::from_millis(500);
        let check_interval = Duration::from_millis(25);
        
        // Start the sleep in a task
        let sleep_task = tokio::spawn(async move {
            sleep_chunks(duration, &*running_clone, Some(check_interval)).await;
        });
        
        // After 75ms, set running to false (should check 3 times at 25ms intervals)
        tokio::time::sleep(Duration::from_millis(75)).await;
        running.store(false, Ordering::Relaxed);
        
        sleep_task.await.unwrap();
        
        let elapsed = start.elapsed();
        // Should terminate within one check interval after we set running to false
        assert!(elapsed < Duration::from_millis(125));
        assert!(elapsed >= Duration::from_millis(75));
    }
}
