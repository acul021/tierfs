//! Hooks for tests against the real engine (feature `test-hooks`, and the
//! engine's own tests): one pass of the background workers on demand, so
//! a test need not start the workers and wait for them.

use crate::{lock, Result, Tier};

impl Tier {
    /// One pass of an upload worker. Returns how many blobs became clean.
    #[doc(hidden)]
    pub fn test_upload_pass(&self) -> Result<usize> {
        self.upload_pass()
    }

    /// One pass of the evictor as if L1 had no free space: evicts every
    /// evictable blob, then punches every punchable chunk. Returns the
    /// number of evicted blobs.
    #[doc(hidden)]
    pub fn test_evict_all(&self) -> Result<usize> {
        self.evict_to(u64::MAX, u64::MAX, 0)
    }

    /// Runs the queued fetches and fills (the work of the fetch workers)
    /// in this thread until the queue is empty. Returns how many it ran.
    #[doc(hidden)]
    pub fn test_fetch_pass(&self) -> Result<usize> {
        let mut n = 0;
        loop {
            let id = {
                let mut q = lock(&self.fetch);
                match q.queue.pop_front() {
                    Some(id) => {
                        q.queued.remove(&id);
                        id
                    }
                    None => return Ok(n),
                }
            };
            self.background_fetch(id)?;
            n += 1;
        }
    }
}
