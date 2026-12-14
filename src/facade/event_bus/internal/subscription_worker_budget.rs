// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Atomic limit on concurrent synchronous subscription coordinator threads.

use std::sync::Arc;

use qubit_atomic::atomic::primitive::AtomicUsize;

use super::subscription_worker_permit::SubscriptionWorkerPermit;

/// Tracks active and reserved subscription coordinator worker slots.
pub(in crate::facade) struct SubscriptionWorkerBudget {
    /// Current number of running or reserved worker threads.
    pub(in crate::facade) active: AtomicUsize,
    /// Maximum number of subscription workers.
    pub(in crate::facade) limit: usize,
}

impl SubscriptionWorkerBudget {
    /// Reserves one worker slot when the configured limit allows it.
    ///
    /// # Returns
    /// `Some` containing a permit when the active count is below the limit;
    /// otherwise `None`. The reservation is atomic, so concurrent callers
    /// cannot reserve more slots than the limit.
    pub(in crate::facade) fn try_reserve(self: &Arc<Self>) -> Option<SubscriptionWorkerPermit> {
        self.active.try_fetch_inc_up_to(self.limit).ok()?;
        Some(SubscriptionWorkerPermit(self.clone()))
    }
}
