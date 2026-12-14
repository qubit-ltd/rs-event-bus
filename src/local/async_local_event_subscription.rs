// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Cancellation-safe asynchronous receiver for one local mailbox.

use std::future::Future;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::task::Poll;
use std::time::Duration;

use qubit_clock::MonotonicInstant;
use qubit_clock::TimeError;
use qubit_id::Id;

use super::async_local_event_bus_spi::close_mailbox;
use super::internal::AsyncLocalShared;
use super::internal::AsyncMailbox;
use super::local_event_bus_spi::invalid_token_error;
use super::local_event_bus_spi::operation_error;
use super::state::LocalInFlight;
use super::state::LocalQueueState;
use super::state::LocalSettlementHandle;
use super::state::LocalSettlementState;
use crate::error::SpiError;
use crate::spi::AsyncEventSubscriptionSpi;
use crate::spi::DeliveryDisposition;
use crate::spi::ReceiveOutcome;
use crate::spi::SettlementToken;
use crate::spi::SpiFuture;

/// Boxed timer future used to wake a receive poll at its next deadline.
type ReceiveTimer = Pin<Box<dyn Future<Output = Result<(), TimeError>> + Send>>;

/// Asynchronous receiver that owns and settles one local provider mailbox.
#[must_use = "the receiver must stay alive to serve and close its mailbox"]
pub(super) struct AsyncLocalEventSubscription {
    /// Shared async provider queues and outstanding-delivery accounting.
    shared: Arc<AsyncLocalShared>,
    /// Mailbox owned by this subscription.
    mailbox: Arc<AsyncMailbox>,
    /// Provider ID used to validate settlement tokens.
    subscription_id: Id,
    /// Whether close has already unregistered this mailbox.
    closed: bool,
}

impl AsyncLocalEventSubscription {
    /// Creates a runner receiver bound to its async provider mailbox.
    ///
    /// # Parameters
    /// - `shared`: shared provider state.
    /// - `mailbox`: registered queue and wake signal.
    /// - `subscription_id`: identity that issued settlement tokens.
    ///
    /// # Returns
    /// A single-owner asynchronous receiver.
    pub(super) fn new(shared: Arc<AsyncLocalShared>, mailbox: Arc<AsyncMailbox>, subscription_id: Id) -> Self {
        Self {
            shared,
            mailbox,
            subscription_id,
            closed: false,
        }
    }
}

impl AsyncEventSubscriptionSpi for AsyncLocalEventSubscription {
    /// Waits cancellation-safely for a ready queue event or the timeout.
    ///
    /// # Parameters
    /// - `timeout`: maximum wait duration; `Duration::MAX` waits until woken.
    ///
    /// # Returns
    /// A message, timeout, or closed outcome from the mailbox.
    ///
    /// # Errors
    /// Returns an SPI error if timer polling fails or the delivery token
    /// sequence is exhausted; exhaustion retains the queued event.
    fn receive<'a>(&'a mut self, timeout: Duration) -> SpiFuture<'a, Result<ReceiveOutcome, SpiError>> {
        let queue = Arc::clone(&self.mailbox.queue);
        let subscription_id = self.subscription_id;
        let timer = Arc::clone(&self.shared.timer);
        Box::pin(async move {
            if timeout.is_zero() {
                let now = timer.clock().now().elapsed_since_origin();
                let mut state = queue.lock();
                if state.closed {
                    return Ok(ReceiveOutcome::Closed);
                }
                return Ok(pop_message(&mut state, subscription_id, now)?.unwrap_or(ReceiveOutcome::TimedOut));
            }
            let first_now = timer.clock().now();
            let (receive_deadline, mut receive_deadline_error) = if timeout == Duration::MAX {
                (None, None)
            } else {
                match first_now.checked_add(timeout) {
                    Ok(deadline) => (Some(deadline), None),
                    Err(error) => (None, Some(error)),
                }
            };
            let mut waiter = None;
            let mut timer_future: Option<ReceiveTimer> = None;
            let mut timer_wait = None;
            poll_fn(|cx| {
                queue.async_ready.register_or_update(&mut waiter, cx.waker());
                let now = timer.clock().now();
                let now_elapsed = now.elapsed_since_origin();
                let mut state = queue.lock();
                if state.closed {
                    drop(state);
                    drop(waiter.take());
                    return Poll::Ready(Ok(ReceiveOutcome::Closed));
                }
                match pop_message(&mut state, subscription_id, now_elapsed) {
                    Ok(Some(message)) => {
                        drop(state);
                        drop(waiter.take());
                        return Poll::Ready(Ok(message));
                    }
                    Err(error) => {
                        drop(state);
                        drop(waiter.take());
                        return Poll::Ready(Err(error));
                    }
                    Ok(None) => {}
                }
                if let Some(error) = receive_deadline_error.take() {
                    drop(state);
                    drop(waiter.take());
                    return Poll::Ready(Err(SpiError::Operation {
                        provider_id: "local".into(),
                        operation: "receive",
                        resource: Some(queue.topic.as_str().into()),
                        kind: "timer_error",
                        retryable: Some(false),
                        source: Box::new(error),
                    }));
                }
                if receive_deadline.is_some_and(|deadline| now >= deadline) {
                    drop(state);
                    drop(waiter.take());
                    return Poll::Ready(Ok(ReceiveOutcome::TimedOut));
                }
                let delayed = state
                    .next_ready_delay(now_elapsed)
                    .and_then(|delay| now_elapsed.checked_add(delay));
                let wait_deadline = match (delayed, receive_deadline) {
                    (Some(delayed), Some(receive)) => Some(delayed.min(receive.elapsed_since_origin())),
                    (Some(delayed), None) => Some(delayed),
                    (None, Some(receive)) => Some(receive.elapsed_since_origin()),
                    (None, None) => None,
                };
                let mut retired_timer_future = None;
                if let Some(deadline) = wait_deadline {
                    if timer_wait != Some(deadline) {
                        timer_wait = Some(deadline);
                        retired_timer_future = timer_future.take();
                        let timer = Arc::clone(&timer);
                        timer_future = Some(Box::pin(async move {
                            let timer = timer.at(MonotonicInstant::new(now.domain(), deadline))?;
                            timer.await
                        }));
                    }
                } else {
                    timer_wait = None;
                    retired_timer_future = timer_future.take();
                }
                drop(state);
                drop(retired_timer_future);
                if let Some(timer) = timer_future.as_mut()
                    && let Poll::Ready(result) = Future::poll(timer.as_mut(), cx)
                {
                    let completed_timer_future = timer_future.take();
                    timer_wait = None;
                    drop(completed_timer_future);
                    match result {
                        Ok(()) => {
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        Err(error) => {
                            return Poll::Ready(Err(SpiError::Operation {
                                provider_id: "local".into(),
                                operation: "receive",
                                resource: Some(queue.topic.as_str().into()),
                                kind: "timer_error",
                                retryable: Some(false),
                                source: Box::new(error),
                            }));
                        }
                    }
                }
                Poll::Pending
            })
            .await
        })
    }

    /// Applies an idempotent disposition to a token issued by this mailbox.
    ///
    /// # Parameters
    /// - `token`: provider-issued token to settle.
    /// - `disposition`: accept, retry, or reject action.
    ///
    /// # Returns
    /// A future that completes after the event is requeued or released.
    ///
    /// # Errors
    /// Returns an SPI error for a foreign, unknown, or conflicting token.
    fn settle<'a>(
        &'a mut self,
        token: &SettlementToken,
        disposition: DeliveryDisposition,
    ) -> SpiFuture<'a, Result<(), SpiError>> {
        let queue = Arc::clone(&self.mailbox.queue);
        let subscription_id = self.subscription_id;
        let belongs = token.belongs_to(subscription_id);
        let settlement = token.downcast_ref::<LocalSettlementHandle>().cloned();
        Box::pin(async move {
            if !belongs {
                return Err(invalid_token_error(Some(queue.topic.as_str()), "foreign_subscription"));
            }
            let settlement =
                settlement.ok_or_else(|| invalid_token_error(Some(queue.topic.as_str()), "unknown_token"))?;
            let mut state = queue.lock();
            let mut token_state = settlement.lock().unwrap_or_else(PoisonError::into_inner);
            if !Arc::ptr_eq(&state.receiver_identity, &token_state.receiver_identity) {
                return Err(invalid_token_error(Some(queue.topic.as_str()), "foreign_receiver"));
            }
            if let Some(previous) = token_state.disposition {
                return if previous == disposition {
                    Ok(())
                } else {
                    Err(invalid_token_error(
                        Some(queue.topic.as_str()),
                        "conflicting_disposition",
                    ))
                };
            }
            let Some(delivery) = state.in_flight.get(token_state.token_id.as_ref()) else {
                return Err(invalid_token_error(Some(queue.topic.as_str()), "unknown_token"));
            };
            if !Arc::ptr_eq(&delivery.settlement, &settlement) {
                return Err(invalid_token_error(Some(queue.topic.as_str()), "unknown_token"));
            }
            if disposition == DeliveryDisposition::Retry {
                drop(token_state);
                drop(state);
                let now = self.shared.timer.clock().now().elapsed_since_origin();
                let mut state = queue.lock();
                let mut token_state = settlement.lock().unwrap_or_else(PoisonError::into_inner);
                if !Arc::ptr_eq(&state.receiver_identity, &token_state.receiver_identity) {
                    return Err(invalid_token_error(Some(queue.topic.as_str()), "foreign_receiver"));
                }
                if state.closed || self.shared.closed.load() {
                    return Err(invalid_token_error(Some(queue.topic.as_str()), "unknown_token"));
                }
                if let Some(previous) = token_state.disposition {
                    return if previous == disposition {
                        Ok(())
                    } else {
                        Err(invalid_token_error(
                            Some(queue.topic.as_str()),
                            "conflicting_disposition",
                        ))
                    };
                }
                let Some(delivery) = state.in_flight.get(token_state.token_id.as_ref()) else {
                    return Err(invalid_token_error(Some(queue.topic.as_str()), "unknown_token"));
                };
                if !Arc::ptr_eq(&delivery.settlement, &settlement) {
                    return Err(invalid_token_error(Some(queue.topic.as_str()), "unknown_token"));
                }
                let delivery = state
                    .in_flight
                    .remove(token_state.token_id.as_ref())
                    .expect("validated in-flight delivery");
                state.enqueue_front_at(delivery.event, now);
                token_state.disposition = Some(disposition);
                drop(token_state);
                drop(state);
                queue.async_ready.notify_all();
                self.shared.changed.notify_all();
                return Ok(());
            }
            let delivery = state
                .in_flight
                .remove(token_state.token_id.as_ref())
                .expect("validated in-flight delivery");
            self.shared.outstanding.release(1, delivery.event.weight_bytes);
            token_state.disposition = Some(disposition);
            drop(token_state);
            drop(state);
            queue.async_ready.notify_all();
            self.shared.changed.notify_all();
            Ok(())
        })
    }

    /// Closes this mailbox and discards its unsettled ephemeral deliveries.
    ///
    /// # Returns
    /// A future that completes after the mailbox is unregistered and woken.
    ///
    /// # Errors
    /// This local mailbox close path does not produce an SPI error.
    fn close<'a>(&'a mut self) -> SpiFuture<'a, Result<(), SpiError>> {
        let shared = Arc::clone(&self.shared);
        let mailbox = Arc::clone(&self.mailbox);
        Box::pin(async move {
            close_mailbox(&shared, &mailbox);
            self.closed = true;
            Ok(())
        })
    }
}

impl Drop for AsyncLocalEventSubscription {
    /// Closes the mailbox when explicit asynchronous close was not completed.
    fn drop(&mut self) {
        if !self.closed {
            close_mailbox(&self.shared, &self.mailbox);
        }
    }
}

/// Moves one ready event into flight and creates its settlement token.
///
/// # Parameters
/// - `state`: queue state containing pending and in-flight deliveries.
/// - `subscription_id`: identity bound to the generated settlement token.
///
/// # Returns
/// `Ok(Some(ReceiveOutcome::Message))` when an event is ready, or `Ok(None)`
/// when no event is eligible.
///
/// # Errors
/// Returns `settlement_token_exhausted` if no new token can be issued, keeping
/// the event queued with its existing capacity reservation.
fn pop_message(
    state: &mut LocalQueueState<Duration>,
    subscription_id: Id,
    now: Duration,
) -> Result<Option<ReceiveOutcome>, SpiError> {
    let Some(mut event) = state.pop_ready(now) else {
        return Ok(None);
    };
    let Some(next) = state.next_delivery_token.checked_add(1) else {
        let error = operation_error("receive", Some(event.topic.as_str()), "settlement_token_exhausted");
        state.enqueue_front_at(event, now);
        return Err(error);
    };
    state.next_delivery_token = next;
    let token_id = format!("{}:{next}", event.event_id()).into_boxed_str();
    let settlement = Arc::new(Mutex::new(LocalSettlementState {
        token_id: token_id.clone(),
        receiver_identity: Arc::clone(&state.receiver_identity),
        disposition: None,
    }));
    event.record_delivery_attempt();
    state.in_flight.insert(
        token_id,
        LocalInFlight {
            event: event.clone(),
            settlement: settlement.clone(),
        },
    );
    Ok(Some(ReceiveOutcome::Message(
        event.into_inbound(subscription_id, settlement),
    )))
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::any::TypeId;
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;
    use std::time::Duration;
    use std::time::SystemTime;

    use qubit_id::Id;

    use crate::error::SpiError;
    use crate::local::AsyncLocalEventBusSpi;
    use crate::local::LocalEventBusConfig;
    use crate::model::EventId;
    use crate::model::ProviderOptions;
    use crate::model::StartPosition;
    use crate::model::SubscriberId;
    use crate::model::SubscriptionDurability;
    use crate::spi::AsyncEventBusSpi;
    use crate::spi::OutboundMessage;
    use crate::spi::ReceiveOutcome;
    use crate::spi::SpiSubscriptionRequest;
    use crate::spi::TopicAddress;
    use crate::spi::TransportPayload;

    /// Polls operations arranged to complete immediately, including exhausted
    /// receive.
    fn ready<F: Future>(future: F) -> F::Output {
        match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("exhausted receive must return an error immediately"),
        }
    }

    /// Token exhaustion retains the pending event and its reservation until
    /// close.
    #[test]
    fn test_token_exhaustion_preserves_pending_weight_until_close() {
        let weight = NonZeroUsize::new(7).expect("positive weight");
        let config = LocalEventBusConfig::new()
            .max_total_outstanding(1)
            .max_total_outstanding_weight_bytes(weight);
        let spi = AsyncLocalEventBusSpi::new(&config).expect("valid config");
        let topic = TopicAddress::new("local.token.exhaustion").expect("valid topic");
        let request = SpiSubscriptionRequest::new(
            Id::new(1),
            topic.clone(),
            SubscriberId::new("exhausted").expect("valid subscriber"),
            None,
            SubscriptionDurability::Ephemeral,
            StartPosition::New,
            ProviderOptions::new(),
            TypeId::of::<u32>(),
        );
        let mut receiver = ready(spi.subscribe(request)).expect("subscription");
        let message = OutboundMessage::new(
            topic.clone(),
            EventId::new("retained").expect("valid ID"),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
            None,
            TransportPayload::Native(Arc::new(7_u32)),
        )
        .with_native_payload_weight_bytes(weight);
        let _ = ready(spi.publish(message)).expect("admitted event");
        let queue = spi.shared.state.lock().expect("bus lock").mailboxes_for_topic(&topic)[0]
            .queue
            .clone();
        queue.lock().next_delivery_token = u64::MAX;
        for timeout in [Duration::ZERO, Duration::MAX] {
            let result = ready(receiver.receive(timeout));
            let state = queue.lock();
            assert_eq!(state.pending_count(), 1, "failed receive must retain the event");
            assert!(state.in_flight.is_empty(), "failed receive must not issue a token");
            assert_eq!(state.next_delivery_token, u64::MAX);
            drop(state);
            assert!(matches!(
                result,
                Err(SpiError::Operation {
                    operation: "receive",
                    kind: "settlement_token_exhausted",
                    retryable: Some(false),
                    ..
                })
            ));
        }
        assert!(
            !spi.shared.outstanding.try_acquire(1),
            "pending event keeps the only count slot"
        );
        ready(receiver.close()).expect("close removes retained event");
        assert!(
            spi.shared.outstanding.try_acquire(weight.get()),
            "close returns the full count and weight reservation"
        );
        assert!(!spi.shared.outstanding.try_acquire(1), "the count limit is exactly one");
        spi.shared.outstanding.release(1, weight.get());
    }

    #[test]
    fn test_settle_and_shutdown_release_the_full_shared_budget() {
        let weight = NonZeroUsize::new(7).expect("positive weight");
        let config = LocalEventBusConfig::new()
            .max_total_outstanding(1)
            .max_total_outstanding_weight_bytes(weight);
        let spi = AsyncLocalEventBusSpi::new(&config).expect("valid config");
        let topic = TopicAddress::new("local.settle.shutdown.budget").expect("valid topic");
        let request = SpiSubscriptionRequest::new(
            Id::new(2),
            topic.clone(),
            SubscriberId::new("budget").expect("valid subscriber"),
            None,
            SubscriptionDurability::Ephemeral,
            StartPosition::New,
            ProviderOptions::new(),
            TypeId::of::<u32>(),
        );
        let mut receiver = ready(spi.subscribe(request)).expect("subscription");
        let publish = |id: &str| {
            OutboundMessage::new(
                topic.clone(),
                EventId::new(id).expect("valid ID"),
                SystemTime::UNIX_EPOCH,
                Default::default(),
                None,
                None,
                TransportPayload::Native(Arc::new(7_u32)),
            )
            .with_native_payload_weight_bytes(weight)
        };

        let _ = ready(spi.publish(publish("settled"))).expect("admitted event");
        let ReceiveOutcome::Message(mut message) = ready(receiver.receive(Duration::ZERO)).expect("receive") else {
            panic!("published event must be received");
        };
        ready(receiver.settle(
            &message.take_settlement().expect("settlement token"),
            crate::spi::DeliveryDisposition::Accept,
        ))
        .expect("settlement succeeds");
        assert!(
            spi.shared.outstanding.try_acquire(weight.get()),
            "terminal settlement releases budget"
        );
        assert!(
            !spi.shared.outstanding.try_acquire(1),
            "only one count slot is available"
        );
        spi.shared.outstanding.release(1, weight.get());

        let _ = ready(spi.publish(publish("shutdown"))).expect("admitted event");
        assert_eq!(
            crate::spi::ShutdownOutcome::Complete,
            ready(spi.shutdown(crate::spi::ShutdownMode::Immediate)).expect("shutdown")
        );
        ready(receiver.close()).expect("repeated close is harmless");
        drop(receiver);
        assert!(
            spi.shared.outstanding.try_acquire(weight.get()),
            "shutdown releases pending budget"
        );
        assert!(
            !spi.shared.outstanding.try_acquire(1),
            "shutdown leaves no count reservation"
        );
        spi.shared.outstanding.release(1, weight.get());
        assert_eq!(
            crate::spi::ShutdownOutcome::Complete,
            ready(spi.shutdown(crate::spi::ShutdownMode::Immediate)).expect("repeated shutdown")
        );
    }
}
