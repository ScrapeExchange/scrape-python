//! Process-wide metrics shared by every server: the connection table
//! and the descriptor budget the listeners depend on.

/// Process-wide numbers that are not per queue: the connection table
/// and the descriptor budget the listener depends on. Rendered next to
/// the queue families so an imminent EMFILE is visible before the
/// listener stops accepting.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessStats {
    /// Client connections currently open on the RESP listener.
    pub connections: u64,
    /// `BACKLOG_MAX_CONNECTIONS`: the cap the semaphore enforces.
    pub connection_limit: u64,
    /// Descriptors this process holds right now.
    pub open_fds: u64,
    /// `RLIMIT_NOFILE` soft limit: what `accept()` fails against.
    pub fd_limit: u64,
}

/// Snapshot the descriptor budget.
///
/// `open_fds` is one higher than the real count: the `read_dir`
/// iterator itself holds a descriptor while it is being counted.
pub fn process_stats(connections: u64, connection_limit: u64) -> ProcessStats {
    ProcessStats {
        connections,
        connection_limit,
        open_fds: std::fs::read_dir("/proc/self/fd")
            .map(|d| d.count() as u64)
            .unwrap_or(0),
        fd_limit: nofile_soft_limit(),
    }
}

fn nofile_soft_limit() -> u64 {
    // SAFETY: getrlimit writes into the struct handed to it and reads
    // nothing else; the struct is fully initialised before the call.
    let mut rl: libc::rlimit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: see above.
    let rc: i32 = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) };
    match rc {
        0 => rl.rlim_cur,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_stats_reads_the_real_descriptor_budget() {
        let s: ProcessStats = process_stats(3, 512);
        assert_eq!(s.connections, 3);
        assert_eq!(s.connection_limit, 512);
        assert!(s.open_fds > 0);
        assert!(s.fd_limit > 0);
        // A test process always has at least stdin/stdout/stderr.
        assert!(s.open_fds >= 3);
    }
}
