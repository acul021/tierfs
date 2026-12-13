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

    /// The sweep of L1 files without any chunk that the evictor runs when
    /// it starts, and the deletes it queues.
    #[doc(hidden)]
    pub fn test_sweep_empty_l1(&self) {
        self.sweep_empty_l1();
        self.retry_evict_deletes();
    }

    /// Runs the queued fetches and fills, those of the read cache included
    /// (the work of the fetch workers), in this thread until the queue is
    /// empty. Returns how many it ran.
    #[doc(hidden)]
    pub fn test_fetch_pass(&self) -> Result<usize> {
        let mut n = 0;
        loop {
            let work = lock(&self.fetch).next_work();
            match work {
                Some(crate::FetchWork::Fetch(id)) => self.background_fetch(id)?,
                Some(crate::FetchWork::Cache(job)) => self.run_cache_job(job),
                None => return Ok(n),
            }
            n += 1;
        }
    }
}
