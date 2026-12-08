// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The worker's planned-stop drain: how many client write streams are open and
//! whether the worker still admits new ones.
//!
//! A stop signal flips the worker to draining. From then on a new write stream
//! is refused with a retryable error, the streams already open run to their
//! commit, and the worker exits once their count reaches zero or the drain
//! timeout passes. Reads are not part of this state.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How often `wait_idle` looks at the stream count.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Default)]
pub struct WriteDrain {
    draining: AtomicBool,
    open: AtomicUsize,
}

/// Counts one open write stream for as long as it lives.
pub struct WriteTicket {
    drain: Arc<WriteDrain>,
}

impl Drop for WriteTicket {
    fn drop(&mut self) {
        self.drain.open.fetch_sub(1, Ordering::SeqCst);
    }
}

impl WriteDrain {
    /// Counts a new write stream. The stream is counted before the caller
    /// looks at `is_draining`, so a drain that starts at the same moment
    /// either sees the stream in its count or is seen by the caller.
    pub fn enter(self: &Arc<Self>) -> WriteTicket {
        self.open.fetch_add(1, Ordering::SeqCst);
        WriteTicket {
            drain: self.clone(),
        }
    }

    pub fn start_drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn open_streams(&self) -> usize {
        self.open.load(Ordering::SeqCst)
    }

    /// Waits until no write stream is open. Returns false when `timeout`
    /// passes first. A zero timeout only looks once.
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if self.open_streams() == 0 {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            std::thread::sleep(POLL_INTERVAL.min(deadline - now));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tickets_count_open_streams() {
        let drain = Arc::new(WriteDrain::default());
        assert_eq!(drain.open_streams(), 0);
        let a = drain.enter();
        let b = drain.enter();
        assert_eq!(drain.open_streams(), 2);
        drop(a);
        assert_eq!(drain.open_streams(), 1);
        drop(b);
        assert_eq!(drain.open_streams(), 0);
    }

    // A stream is counted before the draining flag is read, so a drain that
    // starts at the same time cannot miss it: the caller that sees the flag
    // gives its ticket back, the one that does not is waited for.
    #[test]
    fn a_refused_stream_leaves_no_count_behind() {
        let drain = Arc::new(WriteDrain::default());
        let open = drain.enter();
        assert!(!drain.is_draining());

        drain.start_drain();
        assert!(drain.is_draining());

        let refused = drain.enter();
        assert!(drain.is_draining(), "the caller sees the flag and refuses");
        assert_eq!(drain.open_streams(), 2);
        drop(refused);
        assert_eq!(drain.open_streams(), 1, "only the stream that was open");
        drop(open);
        assert_eq!(drain.open_streams(), 0);
    }

    #[test]
    fn wait_idle_returns_at_once_without_streams() {
        let drain = Arc::new(WriteDrain::default());
        let start = Instant::now();
        assert!(drain.wait_idle(Duration::from_secs(5)));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn wait_idle_waits_for_the_last_stream() {
        let drain = Arc::new(WriteDrain::default());
        let ticket = drain.enter();
        let finisher = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(ticket);
        });

        let start = Instant::now();
        assert!(drain.wait_idle(Duration::from_secs(10)));
        assert!(start.elapsed() >= Duration::from_millis(150));
        finisher.join().unwrap();
    }

    #[test]
    fn wait_idle_gives_up_at_the_timeout() {
        let drain = Arc::new(WriteDrain::default());
        let _ticket = drain.enter();

        let start = Instant::now();
        assert!(!drain.wait_idle(Duration::from_millis(150)));
        let waited = start.elapsed();
        assert!(waited >= Duration::from_millis(150));
        assert!(waited < Duration::from_secs(5));
    }

    #[test]
    fn zero_timeout_looks_once() {
        let drain = Arc::new(WriteDrain::default());
        assert!(drain.wait_idle(Duration::ZERO));
        let _ticket = drain.enter();
        assert!(!drain.wait_idle(Duration::ZERO));
    }
}
