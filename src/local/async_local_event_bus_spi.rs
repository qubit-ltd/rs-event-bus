// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Runtime-neutral asynchronous in-process transport SPI.

use std::future::Future;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::task::Poll;
use std::time::Duration;

use qubit_clock::MonotonicInstant;
use qubit_clock::StdTimer;
use qubit_clock::Timer;

use super::LocalCapacityMonitor;
use super::LocalEventBusConfig;
use super::async_local_event_subscription::AsyncLocalEventSubscription;
use super::internal::AsyncBusState;
use super::internal::AsyncLocalShared;
use super::internal::AsyncMailbox;
use super::internal::MailboxKey;
use super::local_event_bus_spi::missing_native_payload_weight_error;
use super::local_event_bus_spi::operation_error;
use super::local_event_bus_spi::pre_admission_publish_error;
use super::release_events;
use super::state::LocalEvent;
use super::state::LocalQueue;
use super::state::LocalQueueState;
use crate::error::ConfigurationError;
use crate::error::SpiError;
use crate::model::AdmissionRejectionKind;
use crate::model::AdmissionStatus;
use crate::model::DestinationAdmission;
use crate::model::PublishAcknowledgement;
use crate::model::StartPosition;
use crate::model::SubscriptionDurability;
use crate::spi::AsyncEventBusSpi;
use crate::spi::AsyncEventSubscriptionSpi;
use crate::spi::DelayedDeliveryCapability;
use crate::spi::DurabilityCapability;
use crate::spi::EventBusCapabilities;
use crate::spi::OrderingCapability;
use crate::spi::OutboundMessage;
use crate::spi::PayloadModes;
use crate::spi::PublishGuarantee;
use crate::spi::PublishVisibility;
use crate::spi::ReplayCapability;
use crate::spi::SettlementCapabilities;
use crate::spi::ShutdownMode;
use crate::spi::ShutdownOutcome;
use crate::spi::SpiFuture;
use crate::spi::SpiSubscriptionRequest;
use crate::spi::SubscriptionModes;
use crate::spi::TransportPayload;

/// Asynchronous native-only local backend. Receive waits are driven by wakers;
/// the provider creates no receiver thread per subscription.
///
/// Delayed publications validate known admission rejections before registering
/// the deadline with the configured timer, then recheck provider state after
/// registration succeeds. A timer registration failure therefore does not
/// mask a known rejection. Pre-admission timer failures preserve their
/// `qubit_clock::TimeError` source and report
/// [`crate::model::PublishEffect::NotAccepted`].
///
/// # Examples
///
/// ```
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use qubit_event_bus::registry::AsyncEventBusRegistry;
/// use qubit_event_bus::registry::EventBusConfig;
/// use qubit_event_bus::spi::ShutdownMode;
///
/// let registry = AsyncEventBusRegistry::with_local()?;
/// let bus = registry.create(&EventBusConfig::default()).await?;
/// bus.shutdown(ShutdownMode::Immediate).await?;
/// # Ok(())
/// # }
/// ```
pub struct AsyncLocalEventBusSpi {
    /// Queues and timer shared by async provider operations.
    pub(super) shared: Arc<AsyncLocalShared>,
}

/// Builds a pre-admission publish error while preserving its clock failure.
///
/// # Parameters
/// - `resource`: optional topic associated with the publication.
/// - `kind`: stable provider error classification.
/// - `source`: original timer failure.
///
/// # Returns
/// A non-retryable publish error that records that no destination accepted the
/// message.
fn pre_admission_publish_time_error(
    resource: Option<&str>,
    kind: &'static str,
    source: qubit_clock::TimeError,
) -> SpiError {
    SpiError::Publish {
        provider_id: "local".into(),
        resource: resource.map(Into::into),
        kind,
        retryable: Some(false),
        effect: crate::model::PublishEffect::NotAccepted,
        source: Box::new(source),
    }
}

impl AsyncLocalEventBusSpi {
    /// Creates a monitor sharing this provider's outstanding-capacity
    /// accounting.
    ///
    /// The handle observes shared state rather than capturing a snapshot.
    /// Retaining it does not keep the provider open or reserve capacity for
    /// later publication. It can still read retained counters after
    /// provider shutdown.
    ///
    /// # Returns
    /// A monitor for the provider-wide budget and configured per-subscription
    /// limit.
    pub(crate) fn capacity_monitor(&self) -> LocalCapacityMonitor {
        LocalCapacityMonitor::new(Arc::clone(&self.shared.outstanding), self.shared.capacity())
    }

    /// Creates an async local SPI from validated transport settings.
    ///
    /// # Parameters
    /// - `config`: validated local provider queue limits.
    ///
    /// # Returns
    /// An async local SPI using the standard timer.
    ///
    /// # Errors
    /// Returns `ConfigurationError::InvalidField` if either configured
    /// capacity is zero.
    pub fn new(config: &LocalEventBusConfig) -> Result<Self, ConfigurationError> {
        Self::with_timer(config, Arc::new(StdTimer::new()))
    }

    /// Creates an async local SPI with an injected timer for deterministic
    /// tests.
    ///
    /// # Parameters
    /// - `config`: local provider queue limits.
    /// - `timer`: runtime-neutral timer whose clock domain drives async receive
    ///   timeouts, delayed delivery, and graceful shutdown deadlines.
    ///
    /// # Returns
    /// An async local SPI using the supplied timer.
    ///
    /// # Errors
    /// Returns `ConfigurationError::InvalidField` when either configured
    /// capacity is zero.
    pub fn with_timer(config: &LocalEventBusConfig, timer: Arc<dyn Timer>) -> Result<Self, ConfigurationError> {
        config.validate()?;
        Ok(Self {
            shared: Arc::new(AsyncLocalShared::new(
                config.get_queue_capacity(),
                config.get_max_total_outstanding(),
                config.get_max_total_outstanding_weight_bytes(),
                timer,
            )),
        })
    }
}

impl AsyncEventBusSpi for AsyncLocalEventBusSpi {
    /// Reports the local provider's native, ephemeral, per-key capabilities.
    ///
    /// # Returns
    /// An immutable capability set matching the in-process mailbox behavior.
    fn capabilities(&self) -> EventBusCapabilities {
        EventBusCapabilities::new(
            PayloadModes::Native,
            SettlementCapabilities::AcceptRetryReject,
            OrderingCapability::PerKey,
            DelayedDeliveryCapability::Native,
            DurabilityCapability::Ephemeral,
            SubscriptionModes::EPHEMERAL,
            false,
            ReplayCapability::None,
            PublishGuarantee::Accepted,
            PublishVisibility::DestinationAdmissions,
        )
    }

    /// Broadcasts a native event to every currently indexed topic mailbox.
    ///
    /// # Parameters
    /// - `message`: validated transport event to enqueue.
    ///
    /// # Returns
    /// Per-subscription admission results, including an empty list when no
    /// mailbox is subscribed. A mailbox or provider that closes during
    /// admission rejects only that target, so the result may show partial
    /// acceptance.
    ///
    /// # Errors
    /// Returns an SPI error for encoded payloads, a provider closed before
    /// routing, type conflicts,
    /// an unrepresentable delay deadline, a timer registration failure, or a
    /// missing native weight declaration when weight budgeting is enabled.
    /// Known admission rejections take precedence over timer registration. A
    /// future delay is validated before admission; an unrepresentable deadline
    /// yields `delay_deadline_overflow`, while other registration failures
    /// yield `timer_error`. Both preserve the underlying time error and report
    /// [`crate::model::PublishEffect::NotAccepted`]. Provider state is checked
    /// again after successful registration. Receive-side waiting may fail
    /// independently later.
    fn publish<'a>(&'a self, message: OutboundMessage) -> SpiFuture<'a, Result<PublishAcknowledgement, SpiError>> {
        Box::pin(async move {
            let topic = message.topic().clone();
            if !matches!(message.payload(), TransportPayload::Native(_)) {
                return Err(pre_admission_publish_error(
                    Some(topic.as_str()),
                    "unsupported_payload_mode",
                ));
            }
            let now_instant = self.shared.timer.clock().now();
            let now = now_instant.elapsed_since_origin();
            let mut event = LocalEvent::<Duration>::transport_at(topic.clone(), &message, now).ok_or_else(|| {
                pre_admission_publish_time_error(
                    Some(topic.as_str()),
                    "delay_deadline_overflow",
                    qubit_clock::TimeError::InstantOverflow,
                )
            })?;
            let payload_type = match message.payload() {
                TransportPayload::Native(payload) => payload.as_ref().type_id(),
                TransportPayload::Encoded(_) => unreachable!("encoded payload was rejected above"),
            };
            let validate_admission = |bus: &AsyncBusState| {
                if self.shared.closed.load() {
                    return Err(pre_admission_publish_error(Some(topic.as_str()), "provider_closed"));
                }
                if bus
                    .payload_types
                    .get(&topic)
                    .is_some_and(|previous| *previous != payload_type)
                {
                    return Err(pre_admission_publish_error(Some(topic.as_str()), "topic_type_conflict"));
                }
                if self.shared.outstanding.requires_weight() && message.native_payload_weight_bytes().is_none() {
                    return Err(missing_native_payload_weight_error(topic.as_str()));
                }
                Ok(())
            };
            if let Some(deadline) = event.not_before
                && deadline > now
            {
                {
                    let bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                    validate_admission(&bus)?;
                }
                let deadline = MonotonicInstant::new(now_instant.domain(), deadline);
                drop(self.shared.timer.at(deadline).map_err(|error| {
                    let kind = if matches!(error, qubit_clock::TimeError::InstantOverflow) {
                        "delay_deadline_overflow"
                    } else {
                        "timer_error"
                    };
                    pre_admission_publish_time_error(Some(topic.as_str()), kind, error)
                })?);
            }
            let mailboxes = {
                let mut bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                validate_admission(&bus)?;
                bus.publish_mailboxes_for_topic(&topic)
            };
            #[cfg(test)]
            crate::internal::test_wait_probe::announce("async_publish_after_route_snapshot");
            if !self.shared.outstanding.requires_weight() {
                event.weight_bytes = 0;
            }
            let mut admissions = Vec::with_capacity(mailboxes.len());
            for mailbox in mailboxes {
                let mut queue = mailbox.queue.lock();
                let rejection = if queue.closed {
                    Some((AdmissionRejectionKind::SubscriptionClosed, "subscription is closed"))
                } else if self.shared.closed.load() {
                    Some((AdmissionRejectionKind::SubscriptionClosed, "provider is closing"))
                } else if queue.pending_count() + queue.in_flight.len() >= mailbox.queue.capacity {
                    Some((
                        AdmissionRejectionKind::SubscriptionCapacity,
                        "subscription queue is full",
                    ))
                } else {
                    self.shared
                        .outstanding
                        .try_reserve(event.weight_bytes)
                        .err()
                        .map(|kind| (kind, "provider outstanding capacity is full"))
                };
                if let Some((
                    kind @ (AdmissionRejectionKind::SubscriptionClosed | AdmissionRejectionKind::SubscriptionCapacity),
                    _,
                )) = rejection
                {
                    self.shared.outstanding.record_rejection(kind);
                }
                let status = if let Some((_, reason)) = rejection {
                    AdmissionStatus::Rejected(reason.into())
                } else {
                    queue.enqueue_back_at(event.clone(), now);
                    AdmissionStatus::Accepted
                };
                drop(queue);
                if status == AdmissionStatus::Accepted {
                    mailbox.queue.async_ready.notify_all();
                }
                admissions.push(if let Some((kind, reason)) = rejection {
                    DestinationAdmission::rejected(mailbox.queue.id, mailbox.queue.subscriber_id.clone(), kind, reason)
                } else {
                    DestinationAdmission::new(mailbox.queue.id, mailbox.queue.subscriber_id.clone(), status)
                });
                #[cfg(test)]
                crate::internal::test_wait_probe::announce("async_publish_between_targets");
            }
            if !admissions.is_empty() {
                self.shared.changed.notify_all();
            }
            admissions.sort_unstable_by_key(DestinationAdmission::subscription_id);
            Ok(PublishAcknowledgement::DestinationAdmissions(admissions))
        })
    }

    /// Creates an ephemeral mailbox for one supported subscription request.
    ///
    /// # Parameters
    /// - `request`: provider-facing subscription identity, topic, and options.
    ///
    /// # Returns
    /// A single-owner asynchronous receiver backed by the new mailbox.
    ///
    /// # Errors
    /// Returns an SPI error for unsupported subscription options, closed state,
    /// topic payload type conflicts, or duplicate subscription IDs.
    fn subscribe<'a>(
        &'a self,
        request: SpiSubscriptionRequest,
    ) -> SpiFuture<'a, Result<Box<dyn AsyncEventSubscriptionSpi>, SpiError>> {
        Box::pin(async move {
            let topic = request.topic().clone();
            if request.durability() != SubscriptionDurability::Ephemeral
                || request.group().is_some()
                || !matches!(request.start_position(), StartPosition::New)
            {
                return Err(operation_error(
                    "subscribe",
                    Some(topic.as_str()),
                    "unsupported_subscription_options",
                ));
            }
            let key = MailboxKey {
                subscription_id: request.subscription_id(),
            };
            let mut bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            if self.shared.closed.load() {
                return Err(operation_error("subscribe", Some(topic.as_str()), "provider_closed"));
            }
            if bus
                .payload_types
                .get(&topic)
                .is_some_and(|previous| *previous != request.payload_type_id())
            {
                return Err(operation_error(
                    "subscribe",
                    Some(topic.as_str()),
                    "topic_type_conflict",
                ));
            }
            let id = request.subscription_id();
            let queue = Arc::new(LocalQueue::<Duration> {
                id,
                topic: topic.clone(),
                subscriber_id: request.subscriber_id().clone(),
                capacity: self.shared.capacity(),
                state: Mutex::new(LocalQueueState::<Duration>::default()),
                ready: Default::default(),
                async_ready: Default::default(),
            });
            let mailbox = Arc::new(AsyncMailbox { queue });
            if !bus.insert_mailbox(key, mailbox.clone()) {
                return Err(operation_error(
                    "subscribe",
                    Some(topic.as_str()),
                    "duplicate_subscription",
                ));
            }
            bus.payload_types.insert(topic, request.payload_type_id());
            drop(bus);
            Ok(Box::new(AsyncLocalEventSubscription::new(
                Arc::clone(&self.shared),
                mailbox,
                request.subscription_id(),
            )) as Box<dyn AsyncEventSubscriptionSpi>)
        })
    }

    /// Closes admission, waits according to the requested mode, and drains all
    /// registered mailboxes. A completed concurrent shutdown outcome takes
    /// precedence over a later graceful timer error; without a cached outcome,
    /// the timer error is returned unchanged.
    ///
    /// # Parameters
    /// - `mode`: immediate close or graceful wait deadline.
    ///
    /// # Returns
    /// The provider shutdown outcome, cached across repeated calls.
    ///
    /// # Errors
    /// Returns an SPI error if the injected timer fails during graceful wait.
    fn shutdown<'a>(&'a self, mode: ShutdownMode) -> SpiFuture<'a, Result<ShutdownOutcome, SpiError>> {
        Box::pin(async move {
            {
                let bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(previous) = bus.outcome {
                    return Ok(previous);
                }
                self.shared.closed.store(true);
            }
            let result = match mode {
                ShutdownMode::Immediate => Ok(ShutdownOutcome::Complete),
                ShutdownMode::Graceful { timeout } => {
                    let started = self.shared.timer.clock().now();
                    let mut wait_registration = None;
                    let mut timer_future = None;
                    poll_fn(|cx| {
                        let next_registration = self.shared.changed.register(cx.waker());
                        let busy = {
                            let bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                            bus.mailboxes.values().any(|mailbox| {
                                let queue = mailbox.queue.lock();
                                !queue.is_pending_empty() || !queue.in_flight.is_empty()
                            })
                        };
                        let retired = wait_registration.replace(next_registration);
                        drop(retired);
                        if !busy {
                            return Poll::Ready(Ok(ShutdownOutcome::Complete));
                        }
                        let now = self.shared.timer.clock().now();
                        let elapsed = now.duration_since(started);
                        let remaining = if timeout == Duration::MAX {
                            None
                        } else {
                            let Ok(elapsed) = elapsed else {
                                return Poll::Ready(Err(operation_error("shutdown", None, "clock_error")));
                            };
                            let Some(remaining) = timeout.checked_sub(elapsed) else {
                                return Poll::Ready(Ok(ShutdownOutcome::TimedOut));
                            };
                            if remaining.is_zero() {
                                return Poll::Ready(Ok(ShutdownOutcome::TimedOut));
                            }
                            Some(remaining)
                        };
                        if let (None, Some(remaining)) = (timer_future.as_ref(), remaining) {
                            let timer = Arc::clone(&self.shared.timer);
                            let deadline = now.checked_add(remaining);
                            timer_future = Some(Box::pin(async move {
                                let deadline = deadline.map_err(|error| SpiError::Operation {
                                    provider_id: "local".into(),
                                    operation: "shutdown",
                                    resource: None,
                                    kind: "timer_error",
                                    retryable: Some(false),
                                    source: Box::new(error),
                                })?;
                                let timer = timer.at(deadline).map_err(|error| SpiError::Operation {
                                    provider_id: "local".into(),
                                    operation: "shutdown",
                                    resource: None,
                                    kind: "timer_error",
                                    retryable: Some(false),
                                    source: Box::new(error),
                                })?;
                                timer.await.map_err(|error| SpiError::Operation {
                                    provider_id: "local".into(),
                                    operation: "shutdown",
                                    resource: None,
                                    kind: "timer_error",
                                    retryable: Some(false),
                                    source: Box::new(error),
                                })
                            })
                                as Pin<Box<dyn Future<Output = Result<(), SpiError>> + Send>>);
                        }
                        if let Some(timer) = timer_future.as_mut()
                            && let Poll::Ready(result) = timer.as_mut().poll(cx)
                        {
                            return Poll::Ready(result.map(|()| ShutdownOutcome::TimedOut));
                        }
                        Poll::Pending
                    })
                    .await
                }
            };
            if matches!(mode, ShutdownMode::Graceful { .. }) && result.is_ok() {
                #[cfg(test)]
                crate::internal::test_wait_probe::announce("async_graceful_shutdown_decision");
            }
            let (mailboxes, discarded, result) = {
                let mut bus = self.shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(previous) = bus.outcome {
                    return Ok(previous);
                }
                let result = result?;
                let mailboxes = bus.drain_mailboxes();
                let mut discarded = Vec::new();
                for mailbox in &mailboxes {
                    let mut queue = mailbox.queue.lock();
                    queue.closed = true;
                    let removed = queue.clear_pending();
                    let weight = removed.iter().map(|event| event.weight_bytes).sum();
                    self.shared.outstanding.release(removed.len(), weight);
                    discarded.extend(removed);
                }
                bus.payload_types.clear();
                bus.outcome = Some(result);
                (mailboxes, discarded, result)
            };
            for mailbox in mailboxes {
                mailbox.queue.async_ready.notify_all();
            }
            self.shared.changed.notify_all();
            release_events(discarded);
            Ok(result)
        })
    }
}

/// Closes and unregisters one ephemeral mailbox, discarding all unsettled work.
///
/// The bus lock linearizes close against subscribe and route lookup; the queue
/// lock then prevents a publisher holding an earlier route snapshot from
/// adding work after the mailbox has closed. Repeated calls are harmless.
///
/// # Parameters
/// - `shared`: async provider state that owns the mailbox.
/// - `mailbox`: subscription mailbox to close and remove.
pub(super) fn close_mailbox(shared: &AsyncLocalShared, mailbox: &Arc<AsyncMailbox>) {
    let key = MailboxKey {
        subscription_id: mailbox.queue.id,
    };
    let topic = mailbox.queue.topic.clone();
    let discarded = {
        let mut bus = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut queue = mailbox.queue.lock();
        queue.closed = true;
        let discarded = queue.clear_pending();
        let weight = discarded.iter().map(|event| event.weight_bytes).sum();
        shared.outstanding.release(discarded.len(), weight);
        drop(queue);
        if bus.remove_mailbox_if_same(key, mailbox) && !bus.has_topic(&topic) {
            bus.payload_types.remove(&topic);
        }
        discarded
    };
    mailbox.queue.async_ready.notify_all();
    shared.changed.notify_all();
    release_events(discarded);
}

#[cfg(test)]
mod graceful_retry_tests {
    use std::any::TypeId;
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;
    use std::time::Duration;
    use std::time::SystemTime;

    use qubit_clock::ManualMonotonicClock;
    use qubit_clock::ManualTimer;
    use qubit_clock::MonotonicClock;
    use qubit_id::Id;

    use super::AsyncLocalEventBusSpi;
    use crate::local::LocalEventBusConfig;
    use crate::model::EventId;
    use crate::model::ProviderOptions;
    use crate::model::StartPosition;
    use crate::model::SubscriberId;
    use crate::model::SubscriptionDurability;
    use crate::spi::AsyncEventBusSpi;
    use crate::spi::DeliveryDisposition;
    use crate::spi::OutboundMessage;
    use crate::spi::ReceiveOutcome;
    use crate::spi::ShutdownMode;
    use crate::spi::SpiSubscriptionRequest;
    use crate::spi::TopicAddress;
    use crate::spi::TransportPayload;

    fn ready<F: Future>(future: F) -> F::Output {
        match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("operation must complete immediately"),
        }
    }

    #[test]
    fn test_async_local_graceful_retry_preserves_reservations() {
        let clock = Arc::new(ManualMonotonicClock::new());
        let timer = Arc::new(ManualTimer::from_clock(&clock));
        let weight = NonZeroUsize::new(3).expect("positive weight");
        let config = LocalEventBusConfig::new()
            .max_total_outstanding(1)
            .max_total_outstanding_weight_bytes(weight);
        let spi = AsyncLocalEventBusSpi::with_timer(&config, timer).expect("valid config");
        let monitor = spi.capacity_monitor();
        let topic = TopicAddress::new("local.graceful.retry").expect("valid topic");
        let request = SpiSubscriptionRequest::new(
            Id::new(1),
            topic.clone(),
            SubscriberId::new("graceful-retry").expect("valid subscriber"),
            None,
            SubscriptionDurability::Ephemeral,
            StartPosition::New,
            ProviderOptions::default(),
            TypeId::of::<String>(),
        );
        let mut receiver = ready(spi.subscribe(request)).expect("subscription");
        let message = OutboundMessage::new(
            topic,
            EventId::new("graceful-retry-event").expect("valid event ID"),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
            None,
            TransportPayload::Native(Arc::new(String::from("payload"))),
        )
        .with_native_payload_weight_bytes(weight);
        let _ = ready(spi.publish(message)).expect("event admitted");
        let ReceiveOutcome::Message(mut delivery) = ready(receiver.receive(Duration::ZERO)).expect("receive") else {
            panic!("published event must be received");
        };
        let event_id = delivery.id().clone();
        let token = delivery.take_settlement().expect("settlement token");
        assert_eq!(1, monitor.snapshot().outstanding_count);
        assert_eq!(3, monitor.snapshot().outstanding_weight_bytes);

        let mut graceful = std::pin::pin!(spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(10),
        }));
        assert!(
            graceful
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(Duration::ZERO, clock.now().elapsed_since_origin());

        ready(receiver.settle(&token, DeliveryDisposition::Retry)).expect("Retry preserves delivery");
        assert_eq!(1, monitor.snapshot().outstanding_count);
        assert_eq!(3, monitor.snapshot().outstanding_weight_bytes);
        let ReceiveOutcome::Message(mut retried) = ready(receiver.receive(Duration::ZERO)).expect("retry receive")
        else {
            panic!("retried event must be delivered");
        };
        assert_eq!(&event_id, retried.id(), "Retry keeps the event identity");
        let retry_token = retried.take_settlement().expect("new settlement token");
        assert!(
            ready(receiver.settle(&token, DeliveryDisposition::Accept))
                .expect_err("old token cannot settle redelivery")
                .kind()
                == "invalid_settlement_token"
        );
        ready(receiver.settle(&retry_token, DeliveryDisposition::Accept)).expect("Accept succeeds");
        assert_eq!(0, monitor.snapshot().outstanding_count);
        assert_eq!(0, monitor.snapshot().outstanding_weight_bytes);
        assert!(matches!(
            graceful.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(crate::spi::ShutdownOutcome::Complete)),
        ));
    }

    #[test]
    fn test_async_local_graceful_retry_rejects_cleared_token() {
        let clock = Arc::new(ManualMonotonicClock::new());
        let timer = Arc::new(ManualTimer::from_clock(&clock));
        let weight = NonZeroUsize::new(3).expect("positive weight");
        let config = LocalEventBusConfig::new()
            .max_total_outstanding(1)
            .max_total_outstanding_weight_bytes(weight);
        let spi = AsyncLocalEventBusSpi::with_timer(&config, timer).expect("valid config");
        let monitor = spi.capacity_monitor();
        let topic = TopicAddress::new("local.graceful.retry.cleared").expect("valid topic");
        let request = SpiSubscriptionRequest::new(
            Id::new(2),
            topic.clone(),
            SubscriberId::new("graceful-retry-cleared").expect("valid subscriber"),
            None,
            SubscriptionDurability::Ephemeral,
            StartPosition::New,
            ProviderOptions::default(),
            TypeId::of::<String>(),
        );
        let mut receiver = ready(spi.subscribe(request)).expect("subscription");
        let message = OutboundMessage::new(
            topic,
            EventId::new("graceful-retry-cleared-event").expect("valid event ID"),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
            None,
            TransportPayload::Native(Arc::new(String::from("payload"))),
        )
        .with_native_payload_weight_bytes(weight);
        let _ = ready(spi.publish(message)).expect("event admitted");
        let ReceiveOutcome::Message(mut delivery) = ready(receiver.receive(Duration::ZERO)).expect("receive") else {
            panic!("published event must be received");
        };
        let token = delivery.take_settlement().expect("settlement token");
        let mut graceful = std::pin::pin!(spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(10),
        }));
        assert!(
            graceful
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        ready(receiver.close()).expect("receiver close clears outstanding work");
        assert_eq!(0, monitor.snapshot().outstanding_count);
        assert_eq!(0, monitor.snapshot().outstanding_weight_bytes);
        let error = ready(receiver.settle(&token, DeliveryDisposition::Retry)).expect_err("cleared token is invalid");
        assert_eq!("invalid_settlement_token", error.kind());
        assert!(matches!(
            ready(receiver.receive(Duration::ZERO)).expect("closed receiver reports closed"),
            ReceiveOutcome::Closed,
        ));
        assert!(matches!(
            graceful.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(crate::spi::ShutdownOutcome::Complete)),
        ));
    }
}
