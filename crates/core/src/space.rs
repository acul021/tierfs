//! What `statfs` reports, computed from the space of each layer.
//!
//! The layers form an ordered list, hottest first. Writes land in the first
//! layer and move on towards the colder layers. Each layer has a role:
//!
//! - [`LayerRole::Cache`]: data passes through the layer, and clean copies
//!   can be evicted because a colder layer has them (L1 with an L2).
//! - [`LayerRole::Storage`]: data lives there for good (L2, or L1 when there
//!   is no L2).
//!
//! [`fs_space`] applies these rules:
//!
//! - Total and free come from the storage layers only, summed if there are
//!   several. Free is the free space of each storage layer minus its
//!   `pending` bytes. So `df` shows the size of the storage and, as Used,
//!   what tierfs keeps there (every layer is dedicated to tierfs). Summing
//!   assumes that the storage layers hold disjoint data. A layer that holds
//!   copies of colder data (an L2 in front of an L3) is a cache layer in
//!   this model.
//! - Available is the minimum over every layer a write passes: the headroom
//!   of each cache layer, and the summed headroom of the storage layers.
//!   The headroom of a layer is `free + evictable - pending - min_free`,
//!   never below 0. Evictable bytes count only for cache layers.
//!
//! Available can be smaller than free, like the reserved blocks of ext4: the
//! storage may have room that a write cannot use yet, because it first has
//! to pass through a smaller cache.

/// Whether a layer caches data for a colder layer or stores it for good.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LayerRole {
    Cache,
    Storage,
}

/// The space of one layer, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LayerSpace {
    pub role: LayerRole,
    /// Size of the layer's filesystem.
    pub total: u64,
    /// Free space of the layer's filesystem, as the filesystem reports it.
    pub free: u64,
    /// Bytes eviction could free now (clean copies that a colder layer has,
    /// not pinned, without a writer). Ignored for storage layers.
    pub evictable: u64,
    /// Free space the layer keeps in reserve.
    pub min_free: u64,
    /// Bytes promised but not visible in `free` yet: outstanding `fallocate`
    /// reservations and data that copies in progress still bring in (L1),
    /// or dirty data that still waits for upload (L2).
    pub pending: u64,
}

impl LayerSpace {
    /// Bytes a write can still put into this layer, after evicting what is
    /// evictable and keeping `min_free` and the pending bytes free.
    pub fn headroom(&self) -> u64 {
        let evictable = match self.role {
            LayerRole::Cache => self.evictable,
            LayerRole::Storage => 0,
        };
        self.free
            .saturating_add(evictable)
            .saturating_sub(self.pending)
            .saturating_sub(self.min_free)
    }
}

/// The filesystem-wide numbers of `statfs`, in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FsSpace {
    /// `f_blocks`: size of the storage.
    pub total: u64,
    /// `f_bfree`: free space of the storage.
    pub free: u64,
    /// `f_bavail`: bytes a write can use now.
    pub avail: u64,
}

/// Combines the layers (hottest first) into the numbers of `statfs`. See the
/// module docs for the rules. Without a storage layer everything is 0.
pub fn fs_space(layers: &[LayerSpace]) -> FsSpace {
    let storage = layers.iter().filter(|l| l.role == LayerRole::Storage);
    let total = storage.clone().fold(0u64, |a, l| a.saturating_add(l.total));
    let free = storage.clone().fold(0u64, |a, l| {
        a.saturating_add(l.free.saturating_sub(l.pending))
    });
    let stored = storage.fold(0u64, |a, l| a.saturating_add(l.headroom()));
    let avail = layers
        .iter()
        .filter(|l| l.role == LayerRole::Cache)
        .map(LayerSpace::headroom)
        .fold(stored, u64::min);
    FsSpace { total, free, avail }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layer(role: LayerRole, total: u64, free: u64) -> LayerSpace {
        LayerSpace {
            role,
            total,
            free,
            evictable: 0,
            min_free: 0,
            pending: 0,
        }
    }

    #[test]
    fn l1_only_reports_l1_minus_pending_and_min_free() {
        let l1 = LayerSpace {
            pending: 10,
            min_free: 5,
            // A storage layer has nothing to evict.
            evictable: 1000,
            ..layer(LayerRole::Storage, 100, 40)
        };
        let s = fs_space(&[l1]);
        assert_eq!(
            s,
            FsSpace {
                total: 100,
                free: 30,
                avail: 25
            }
        );
    }

    #[test]
    fn l1_only_without_min_free_is_free_minus_pending() {
        let l1 = LayerSpace {
            pending: 10,
            ..layer(LayerRole::Storage, 100, 40)
        };
        assert_eq!(
            fs_space(&[l1]),
            FsSpace {
                total: 100,
                free: 30,
                avail: 30
            }
        );
    }

    #[test]
    fn two_layers_take_size_from_l2_and_avail_from_l1() {
        let l1 = LayerSpace {
            evictable: 300,
            min_free: 50,
            pending: 20,
            ..layer(LayerRole::Cache, 1000, 100)
        };
        let l2 = layer(LayerRole::Storage, 100_000, 60_000);
        // L1 headroom: 100 + 300 - 20 - 50 = 330.
        assert_eq!(
            fs_space(&[l1, l2]),
            FsSpace {
                total: 100_000,
                free: 60_000,
                avail: 330
            }
        );
    }

    #[test]
    fn two_layers_avail_is_bound_by_l2_free() {
        let l1 = LayerSpace {
            evictable: 300,
            ..layer(LayerRole::Cache, 1000, 900)
        };
        let l2 = layer(LayerRole::Storage, 10_000, 200);
        assert_eq!(
            fs_space(&[l1, l2]),
            FsSpace {
                total: 10_000,
                free: 200,
                avail: 200
            }
        );
    }

    #[test]
    fn headroom_floors_at_zero() {
        let l1 = LayerSpace {
            evictable: 10,
            min_free: 500,
            pending: 100,
            ..layer(LayerRole::Cache, 1000, 300)
        };
        assert_eq!(l1.headroom(), 0);
        let l2 = layer(LayerRole::Storage, 10_000, 5000);
        assert_eq!(fs_space(&[l1, l2]).avail, 0);
        // Storage too: pending and min_free above free.
        let only = LayerSpace {
            pending: 50,
            min_free: 60,
            ..layer(LayerRole::Storage, 100, 100)
        };
        assert_eq!(
            fs_space(&[only]),
            FsSpace {
                total: 100,
                free: 50,
                avail: 0
            }
        );
    }

    #[test]
    fn three_layers_with_two_caches() {
        // L1 cache, L2 cache, L3 storage: a write passes both caches.
        let l1 = LayerSpace {
            evictable: 100,
            ..layer(LayerRole::Cache, 1000, 400)
        };
        let l2 = LayerSpace {
            evictable: 50,
            min_free: 100,
            ..layer(LayerRole::Cache, 5000, 350)
        };
        let l3 = layer(LayerRole::Storage, 1_000_000, 700_000);
        let s = fs_space(&[l1, l2, l3]);
        assert_eq!(
            s,
            FsSpace {
                total: 1_000_000,
                free: 700_000,
                avail: 300
            }
        );
        // With a roomy L2 the bound is L1.
        let l2 = layer(LayerRole::Cache, 5000, 5000);
        assert_eq!(fs_space(&[l1, l2, l3]).avail, 500);
    }

    #[test]
    fn several_storage_layers_are_summed() {
        let l1 = LayerSpace {
            evictable: 10_000,
            ..layer(LayerRole::Cache, 1000, 1000)
        };
        let l2 = layer(LayerRole::Storage, 10_000, 100);
        let l3 = layer(LayerRole::Storage, 50_000, 200);
        assert_eq!(
            fs_space(&[l1, l2, l3]),
            FsSpace {
                total: 60_000,
                free: 300,
                avail: 300
            }
        );
    }

    #[test]
    fn no_storage_layer_is_all_zero() {
        assert_eq!(fs_space(&[]), FsSpace::default());
        let l1 = layer(LayerRole::Cache, 1000, 1000);
        assert_eq!(fs_space(&[l1]), FsSpace::default());
    }
}
