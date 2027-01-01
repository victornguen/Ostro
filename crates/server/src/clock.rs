//! The time the leader decides with.

use std::time::Duration;

use ostro_core::model::Ms;
use tokio::time::Instant;

/// This machine's clock, for people to read. The only thing decided by it is that nothing old is removed while it is far
/// from the database's. 0 if it is set before 1970.
pub fn wall() -> Ms {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    Ms::try_from(since.as_millis()).unwrap_or(Ms::MAX)
}

/// The database's time at the takeover plus a monotonic clock: every leader starts from the same clock, and node
/// clocks may differ. The core keeps journaled time from going back, should the database's clock have.
// ponytail: follows changes of the database's clock only at the next takeover; re-anchor slowly if that matters.
#[derive(Clone, Copy)]
pub struct Clock {
    base: Ms,
    at: Instant,
}

impl Clock {
    pub fn new(base: Ms, at: Instant) -> Self {
        Self { base, at }
    }

    pub fn now(&self) -> Ms {
        let elapsed = Ms::try_from(self.at.elapsed().as_millis()).unwrap_or(Ms::MAX);
        self.base.saturating_add(elapsed)
    }

    /// When the monotonic clock reaches `at`; at once if that has passed. At most a day ahead, so that a time years
    /// away cannot overflow an `Instant`; waking early is harmless.
    pub fn instant(&self, at: Ms) -> Instant {
        let ahead = Duration::from_millis(u64::try_from(at.saturating_sub(self.now())).unwrap_or(0));
        Instant::now() + ahead.min(Duration::from_secs(86_400))
    }
}
