// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Fixed-size counters for publication outcomes.

use qubit_atomic::atomic::primitive::AtomicU64;

use super::PublishMetricsSnapshot;
use crate::model::PublishAcknowledgement;
use crate::model::PublishReceipt;

/// Per-facade publication counters shared by facade clones.
#[derive(Default)]
pub(crate) struct PublishMetrics {
    /// Public publish calls admitted for processing.
    attempts: AtomicU64,
    /// Public publish calls that returned errors.
    errors: AtomicU64,
    /// Asynchronous publish futures dropped after polling but before returning.
    cancelled: AtomicU64,
    /// Receipts where an interceptor stopped dispatch.
    dropped: AtomicU64,
    /// Provider accepts without destination detail.
    opaque_accepted: AtomicU64,
    /// Provider sends returned without confirmation.
    sent_unconfirmed: AtomicU64,
    /// Receipts with an empty destination report.
    zero_destinations: AtomicU64,
    /// Total provider-reported accepted destinations.
    accepted_destinations: AtomicU64,
    /// Total provider-reported filtered destinations.
    filtered_destinations: AtomicU64,
    /// Total provider-reported rejected destinations.
    rejected_destinations: AtomicU64,
}

impl PublishMetrics {
    /// Records one public publish attempt.
    /// Increments the attempt counter with saturating arithmetic.
    pub(crate) fn record_attempt(&self) {
        Self::increment(&self.attempts, 1);
    }

    /// Records one failed public call.
    /// Increments the error counter with saturating arithmetic.
    pub(crate) fn record_error(&self) {
        Self::increment(&self.errors, 1);
    }

    /// Records one polled asynchronous publish that ended before returning.
    /// Increments the cancellation counter with saturating arithmetic.
    pub(crate) fn record_cancelled(&self) {
        Self::increment(&self.cancelled, 1);
    }

    /// Records one successful public call and its provider-reported outcome.
    ///
    /// # Parameters
    /// - `receipt`: admission result returned from the publish path.
    ///
    /// Updates the outcome counters using the receipt's provider report.
    pub(crate) fn record_receipt(&self, receipt: &PublishReceipt) {
        match receipt.acknowledgement() {
            PublishAcknowledgement::DroppedByInterceptor => Self::increment(&self.dropped, 1),
            PublishAcknowledgement::Accepted { .. } => Self::increment(&self.opaque_accepted, 1),
            PublishAcknowledgement::SentUnconfirmed => Self::increment(&self.sent_unconfirmed, 1),
            PublishAcknowledgement::DestinationAdmissions(_) => {
                if let Some(summary) = receipt.admission_summary() {
                    if summary.accepted == 0 && summary.filtered == 0 && summary.rejected == 0 {
                        Self::increment(&self.zero_destinations, 1);
                    }
                    Self::increment(&self.accepted_destinations, summary.accepted as u64);
                    Self::increment(&self.filtered_destinations, summary.filtered as u64);
                    Self::increment(&self.rejected_destinations, summary.rejected as u64);
                }
            }
        }
    }

    /// Loads each counter independently using relaxed ordering.
    ///
    /// # Returns
    /// A point-in-time snapshot; concurrent counters may reflect different
    /// instants.
    pub(crate) fn snapshot(&self) -> PublishMetricsSnapshot {
        PublishMetricsSnapshot {
            attempts: self.attempts.load_relaxed(),
            errors: self.errors.load_relaxed(),
            cancelled: self.cancelled.load_relaxed(),
            dropped: self.dropped.load_relaxed(),
            opaque_accepted: self.opaque_accepted.load_relaxed(),
            zero_destinations: self.zero_destinations.load_relaxed(),
            accepted_destinations: self.accepted_destinations.load_relaxed(),
            filtered_destinations: self.filtered_destinations.load_relaxed(),
            rejected_destinations: self.rejected_destinations.load_relaxed(),
        }
    }

    /// Loads the unconfirmed-send count independently using relaxed ordering.
    pub(crate) fn sent_unconfirmed_count(&self) -> u64 {
        self.sent_unconfirmed.load_relaxed()
    }

    /// Adds `amount` without wrapping the counter on overflow.
    ///
    /// # Parameters
    /// - `counter`: atomic counter to update.
    /// - `amount`: increment to add.
    fn increment(counter: &AtomicU64, amount: u64) {
        counter.relaxed().fetch_saturating_add(amount);
    }
}

#[cfg(test)]
mod tests {
    use super::PublishMetrics;
    use crate::model::EventId;
    use crate::model::ProviderId;
    use crate::model::PublishAcknowledgement;
    use crate::model::PublishReceipt;

    #[test]
    fn test_sent_unconfirmed_count_is_once_per_receipt_and_saturates() {
        let metrics = PublishMetrics::default();
        let receipt = PublishReceipt::new(
            EventId::new("unconfirmed").unwrap(),
            None,
            ProviderId::new("metrics-test").unwrap(),
            PublishAcknowledgement::SentUnconfirmed,
        );
        metrics.record_receipt(&receipt);
        assert_eq!(1, metrics.sent_unconfirmed_count());
        metrics.sent_unconfirmed.store_relaxed(u64::MAX);
        metrics.record_receipt(&receipt);
        assert_eq!(u64::MAX, metrics.sent_unconfirmed_count());
        assert_eq!(0, metrics.snapshot().opaque_accepted);
    }
}
