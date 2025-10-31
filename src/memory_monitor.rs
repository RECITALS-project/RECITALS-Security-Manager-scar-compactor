use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use sysinfo::{System, Pid};
use tracing::{info, warn, debug};

use crate::utils::sleep_chunks;

pub struct MemoryMonitor {
    running: Arc<AtomicBool>,
    system: System,
    process_id: Pid,
}

impl MemoryMonitor {
    pub fn new(running: Arc<AtomicBool>) -> Self {
        let mut system = System::new();
        system.refresh_all();
        
        let process_id = sysinfo::get_current_pid().expect("Failed to get current process ID");
        
        Self {
            running,
            system,
            process_id,
        }
    }

    pub async fn start_monitoring(&mut self) {
        info!("🔍 Memory monitoring worker thread started");
        
        const MONITORING_INTERVAL_SECS: u64 = 30;
        let sleep_duration = Duration::from_secs(MONITORING_INTERVAL_SECS);
        
        while self.running.load(Ordering::Relaxed) {
            self.report_memory_usage();
            
            // Sleep with frequent shutdown checks
            sleep_chunks(sleep_duration, &self.running, None).await;
        }
        
        info!("Memory monitoring worker thread stopped");
    }

    fn report_memory_usage(&mut self) {
        // Refresh only our specific process
        self.system.refresh_processes(sysinfo::ProcessesToUpdate::Some(&[self.process_id]), false);
        
        if let Some(process) = self.system.process(self.process_id) {
            // sysinfo returns memory in bytes
            let memory_bytes = process.memory();
            let virtual_memory_bytes = process.virtual_memory();
            
            // Convert to KB and MB
            let memory_kb = memory_bytes / 1024;
            let virtual_memory_kb = virtual_memory_bytes / 1024;
            let memory_mb = memory_kb as f64 / 1024.0;
            let virtual_memory_mb = virtual_memory_kb as f64 / 1024.0;
            
            debug!(
                "📊 Process {} Memory - RSS: {:.2} MB ({} KB), Virtual: {:.2} MB ({} KB), CPU: {:.1}%",
                self.process_id,
                memory_mb,
                memory_kb,
                virtual_memory_mb,
                virtual_memory_kb,
                process.cpu_usage()
            );
            
        } else {
            warn!("Failed to get process information for PID: {}", self.process_id);
        }
    }
}
