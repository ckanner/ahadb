//! Child process counters. RSS is the lifetime peak, not a delta.
use nix::sys::resource::{UsageWho, getrusage};
use nix::sys::time::TimeValLike;

pub struct Usage {
    pub user: i64,
    pub system: i64,
    pub peak: u64,
    pub written: u64,
}

impl Usage {
    pub fn now() -> Self {
        let stats = getrusage(UsageWho::RUSAGE_SELF).unwrap();
        #[cfg(target_os = "macos")]
        let (peak, written) = {
            use libproc::libproc::pid_rusage::{RUsageInfoV2, pidrusage};
            let io = pidrusage::<RUsageInfoV2>(std::process::id() as i32).unwrap();
            (stats.max_rss() as u64, io.ri_diskio_byteswritten)
        };
        #[cfg(target_os = "linux")]
        let (peak, written) = {
            let io = std::fs::read_to_string("/proc/self/io").unwrap();
            let written = io
                .lines()
                .find_map(|l| l.strip_prefix("write_bytes: "))
                .unwrap()
                .parse()
                .unwrap();
            (stats.max_rss() as u64 * 1024, written)
        };
        Self {
            user: stats.user_time().num_microseconds(),
            system: stats.system_time().num_microseconds(),
            peak,
            written,
        }
    }
}
