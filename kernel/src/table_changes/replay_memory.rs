//! Admission for buffers owned by CDF range discovery and replay.

use std::fmt::Debug;
use std::sync::Arc;

use delta_kernel_derive::internal_api;

use crate::{KernelError, KernelResult};

/// Supplies independent reservations for buffers that overlap during replay.
#[internal_api]
pub(crate) trait TableChangesReplayMemory: Debug + Send + Sync {
    /// Returns an empty reservation.
    fn new_reservation(&self) -> Box<dyn TableChangesMemoryReservation>;
}

/// Holds replay memory in the connector's pool for the lifetime of an allocation.
#[internal_api]
pub(crate) trait TableChangesMemoryReservation: Debug + Send + Sync {
    /// Sets the total admitted bytes, returning an error if the pool refuses the increase.
    ///
    /// Decreases must succeed. A failed increase leaves the held charge unchanged.
    /// Dropping the reservation releases the entire charge.
    fn resize(&mut self, bytes: usize) -> KernelResult<()>;
}

#[derive(Debug, Default)]
pub(crate) struct ReplayReservation {
    reservation: Option<Box<dyn TableChangesMemoryReservation>>,
    bytes: usize,
}

impl ReplayReservation {
    pub(crate) fn new(memory: Option<&Arc<dyn TableChangesReplayMemory>>) -> Self {
        Self {
            reservation: memory.map(|memory| memory.new_reservation()),
            bytes: 0,
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.reservation.is_some()
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> KernelResult<()> {
        if bytes != self.bytes
            && let Some(reservation) = self.reservation.as_mut()
        {
            reservation.resize(bytes)?;
            self.bytes = bytes;
        }
        Ok(())
    }

    pub(crate) fn grow(&mut self, bytes: usize) -> KernelResult<()> {
        self.resize(self.bytes.saturating_add(bytes))
    }

    pub(crate) fn shrink(&mut self, bytes: usize) -> KernelResult<()> {
        self.resize(self.bytes.saturating_sub(bytes))
    }

    /// Admits both allocations during a vector resize.
    pub(crate) fn ensure_push_capacity<T>(&mut self, values: &mut Vec<T>) -> KernelResult<()> {
        if self.is_enabled() && values.len() == values.capacity() {
            let old_cap = values.capacity();
            let new_cap = old_cap.saturating_mul(2).max(4);
            self.grow(new_cap.saturating_mul(size_of::<T>()))?;
            values
                .try_reserve_exact(new_cap - values.len())
                .map_err(KernelError::generic_err)?;
            self.shrink(old_cap.saturating_mul(size_of::<T>()))?;
        }
        Ok(())
    }

    pub(crate) fn into_reservation(self) -> KernelResult<Box<dyn TableChangesMemoryReservation>> {
        self.reservation.ok_or_else(|| {
            KernelError::internal_error("CDF replay was initialized without a memory reservation")
        })
    }

    /// Holds enough for both tables while a full hash table grows.
    pub(super) fn ensure_hash_capacity<T>(
        &mut self,
        len: usize,
        capacity: usize,
        reserve: impl FnOnce() -> std::result::Result<(), std::collections::TryReserveError>,
    ) -> KernelResult<()> {
        if self.is_enabled() && len == capacity {
            self.grow(hash_table_bytes::<T>(capacity.saturating_mul(2).max(3)))?;
            reserve().map_err(KernelError::generic_err)?;
            self.shrink(hash_table_bytes::<T>(capacity))?;
        }
        Ok(())
    }
}

pub(crate) fn hash_table_bytes<T>(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    // Include the unused buckets and the control bytes in the SwissTable layout.
    capacity
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<T>() + 1)
        .saturating_add(16)
}

/// Bounds the table created with a request for `entries` usable slots.
pub(super) fn hash_table_reserve_bytes<T>(entries: usize) -> usize {
    if entries == 0 {
        return 0;
    }
    hash_table_bytes::<T>(entries.saturating_add(entries.div_ceil(7)).max(4))
}
