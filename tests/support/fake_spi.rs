// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Deterministic sync and async transport fakes for SPI contract tests.

use std::any::TypeId;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::future::pending;
use std::future::poll_fn;
use std::io::Error as IoError;
use std::mem::take;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use qubit_atomic::atomic::primitive::AtomicBool;
use qubit_atomic::atomic::primitive::AtomicUsize;
use qubit_event_bus::error::SpiError;
use qubit_event_bus::model::EventId;
use qubit_event_bus::model::Headers;
use qubit_event_bus::model::ProviderMessageMetadata;
use qubit_event_bus::model::ProviderOptions;
use qubit_event_bus::model::PublishAcknowledgement;
use qubit_event_bus::model::PublishEffect;
use qubit_event_bus::model::StartPosition;
use qubit_event_bus::model::SubscriberId;
use qubit_event_bus::model::SubscriptionDurability;
use qubit_event_bus::spi::AsyncEventBusSpi;
use qubit_event_bus::spi::AsyncEventSubscriptionSpi;
use qubit_event_bus::spi::DelayedDeliveryCapability;
use qubit_event_bus::spi::DeliveryDisposition;
use qubit_event_bus::spi::DeliveryGap;
use qubit_event_bus::spi::DurabilityCapability;
use qubit_event_bus::spi::EncodedPayload;
use qubit_event_bus::spi::EventBusCapabilities;
use qubit_event_bus::spi::EventBusSpi;
use qubit_event_bus::spi::EventSubscriptionSpi;
use qubit_event_bus::spi::InboundMessage;
use qubit_event_bus::spi::OrderingCapability;
use qubit_event_bus::spi::OutboundMessage;
use qubit_event_bus::spi::PayloadModes;
use qubit_event_bus::spi::PublishGuarantee;
use qubit_event_bus::spi::PublishVisibility;
use qubit_event_bus::spi::ReceiveOutcome;
use qubit_event_bus::spi::ReplayCapability;
use qubit_event_bus::spi::SettlementCapabilities;
use qubit_event_bus::spi::SettlementToken;
use qubit_event_bus::spi::ShutdownMode;
use qubit_event_bus::spi::ShutdownOutcome;
use qubit_event_bus::spi::SpiFuture;
use qubit_event_bus::spi::SpiSubscriptionRequest;
use qubit_event_bus::spi::SubscriptionModes;
use qubit_event_bus::spi::TopicAddress;
use qubit_event_bus::spi::TransportPayload;
use qubit_id::Id;

type SyncQueue = Arc<(Mutex<QueueState>, Condvar)>;
type AsyncQueue = Arc<Mutex<QueueState>>;
type ClosePollHook = Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>;

#[derive(Clone, Copy)]
pub(crate) enum ConformanceTamper {
    NativeValue,
    EncodedBytes,
    ContentType,
    Schema,
    NoSettlement,
    Topic,
    EventId,
    Timestamp,
    Headers,
    OrderingKey,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum ForeignSettlementBehavior {
    #[default]
    Reject,
    Accept,
    WrongError,
    CorruptOwner,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SettlementFault {
    FirstFails(DeliveryDisposition),
    RepeatFails(DeliveryDisposition),
    AcceptsConflict(DeliveryDisposition),
}

#[derive(Default)]
struct QueueState {
    topic: Option<TopicAddress>,
    messages: VecDeque<InboundMessage>,
    in_flight: Option<InboundMessage>,
    unsettled: usize,
    gaps: usize,
    closed: bool,
    settled: HashMap<String, DeliveryDisposition>,
    settlement_dispositions: Vec<DeliveryDisposition>,
    settlement_fault: Option<SettlementFault>,
    disposition_calls: [usize; 3],
    wakers: Vec<Waker>,
    fail_next_receive: bool,
    fail_next_settle: bool,
    fail_settle_always: bool,
    pause_next_settle: bool,
    panic_next_receive: bool,
    manual_time: Duration,
    receive_waiters: usize,
    wake_observations: usize,
    reject_gate: Option<(String, Arc<SettlementGate>)>,
}

#[derive(Default)]
pub(crate) struct SettlementGate {
    released: Mutex<bool>,
    ready: Condvar,
}

impl SettlementGate {
    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.ready.notify_all();
    }

    fn wait(&self) {
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.ready.wait(released).unwrap();
        }
    }
}

pub(crate) fn full_capabilities() -> EventBusCapabilities {
    EventBusCapabilities::new(
        PayloadModes::Native,
        SettlementCapabilities::AcceptRetryReject,
        OrderingCapability::PerSubscription,
        DelayedDeliveryCapability::None,
        DurabilityCapability::Ephemeral,
        SubscriptionModes::EPHEMERAL,
        false,
        ReplayCapability::None,
        PublishGuarantee::Accepted,
        PublishVisibility::Opaque,
    )
}

pub(crate) fn native_no_settlement_capabilities() -> EventBusCapabilities {
    EventBusCapabilities::new(
        PayloadModes::Native,
        SettlementCapabilities::None,
        OrderingCapability::None,
        DelayedDeliveryCapability::None,
        DurabilityCapability::Ephemeral,
        SubscriptionModes::EPHEMERAL,
        false,
        ReplayCapability::None,
        PublishGuarantee::Accepted,
        PublishVisibility::Opaque,
    )
}

fn spi_error(operation: &'static str) -> SpiError {
    if operation == "publish" {
        return SpiError::Publish {
            provider_id: "fake".into(),
            resource: None,
            kind: "fake_failure",
            retryable: Some(false),
            effect: PublishEffect::NotAccepted,
            source: Box::new(IoError::other("injected fake SPI failure before admission")),
        };
    }
    SpiError::Operation {
        provider_id: "fake".into(),
        operation,
        resource: None,
        kind: "fake_failure",
        retryable: Some(false),
        source: Box::new(IoError::other("injected fake SPI failure")),
    }
}

#[derive(Debug)]
struct DropPanicPublishError(Arc<AtomicUsize>);

impl fmt::Display for DropPanicPublishError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("drop-panic provider error")
    }
}

impl Error for DropPanicPublishError {}

impl Drop for DropPanicPublishError {
    fn drop(&mut self) {
        self.0.fetch_add(1);
        panic!("injected provider error drop panic");
    }
}

fn conflicting_settlement_error() -> SpiError {
    SpiError::InvalidSettlementToken {
        provider_id: "fake".into(),
        operation: "settle",
        resource: None,
        reason: "conflicting_disposition",
        retryable: Some(false),
        source: Box::new(IoError::other("settlement disposition is already fixed")),
    }
}

fn foreign_settlement_error() -> SpiError {
    SpiError::InvalidSettlementToken {
        provider_id: "fake".into(),
        operation: "settle",
        resource: None,
        reason: "foreign_subscription",
        retryable: Some(false),
        source: Box::new(IoError::other("settlement token belongs to another receiver")),
    }
}

fn disposition_index(disposition: DeliveryDisposition) -> usize {
    match disposition {
        DeliveryDisposition::Accept => 0,
        DeliveryDisposition::Retry => 1,
        DeliveryDisposition::Reject => 2,
        _ => 0,
    }
}

fn settlement_token_key(token: &SettlementToken) -> String {
    token
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| token.downcast_ref::<&str>().map(|value| (*value).to_owned()))
        .unwrap_or_else(|| "unknown".to_owned())
}

pub(crate) fn subscription_request() -> SpiSubscriptionRequest {
    subscription_request_with_id(1)
}

pub(crate) fn subscription_request_with_id(id: u64) -> SpiSubscriptionRequest {
    SpiSubscriptionRequest::new(
        Id::new(id),
        TopicAddress::new("test.topic").unwrap(),
        SubscriberId::new("test-subscriber").unwrap(),
        None,
        SubscriptionDurability::Ephemeral,
        StartPosition::New,
        ProviderOptions::new(),
        TypeId::of::<u32>(),
    )
}

pub(crate) fn inbound_message(settlement: Option<SettlementToken>) -> InboundMessage {
    InboundMessage::new(
        TopicAddress::new("test.topic").unwrap(),
        EventId::new("event-test").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        TransportPayload::Native(Arc::new(42_u32)),
        settlement,
        Default::default(),
    )
}

pub(crate) fn outbound_message() -> OutboundMessage {
    OutboundMessage::new(
        TopicAddress::new("test.topic").unwrap(),
        EventId::new("event-outbound").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(42_u32)),
    )
}

#[derive(Clone)]
pub(crate) struct FakeEventBusSpi {
    capabilities: EventBusCapabilities,
    capabilities_calls: Arc<AtomicUsize>,
    queues: Arc<Mutex<Vec<(Id, SyncQueue)>>>,
    shutdown_transitions: Arc<Mutex<usize>>,
    calls: Arc<Mutex<Vec<&'static str>>>,
    fail_next_publish: Arc<Mutex<bool>>,
    conformance_tamper: Arc<Mutex<Option<ConformanceTamper>>>,
    foreign_settlement_behavior: ForeignSettlementBehavior,
    foreign_settlement_attempted: Arc<AtomicBool>,
    settlement_fault: Arc<Mutex<Option<SettlementFault>>>,
}

impl FakeEventBusSpi {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::with_capabilities(full_capabilities())
    }

    #[must_use]
    pub(crate) fn with_capabilities(capabilities: EventBusCapabilities) -> Self {
        Self {
            capabilities,
            capabilities_calls: Arc::new(AtomicUsize::new(0)),
            queues: Arc::default(),
            shutdown_transitions: Arc::default(),
            calls: Arc::default(),
            fail_next_publish: Arc::default(),
            conformance_tamper: Arc::default(),
            foreign_settlement_behavior: ForeignSettlementBehavior::default(),
            foreign_settlement_attempted: Arc::default(),
            settlement_fault: Arc::default(),
        }
    }

    #[must_use]
    pub(crate) fn shutdown_transition_count(&self) -> usize {
        *self.shutdown_transitions.lock().unwrap()
    }
    #[must_use]
    #[inline]
    pub(crate) fn capabilities_calls(&self) -> usize {
        self.capabilities_calls.load()
    }
    pub(crate) fn operation_log(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }

    pub(crate) fn enqueue(&self, message: InboundMessage) {
        let queues = self.queues.lock().unwrap().clone();
        for (_, queue) in queues {
            let (lock, ready) = &*queue;
            lock.lock().unwrap().messages.push_back(message_for_copy(&message));
            ready.notify_one();
        }
    }
    pub(crate) fn fail_next_publish(&self) {
        *self.fail_next_publish.lock().unwrap() = true;
    }
    pub(crate) fn tamper_conformance_message(&self, tamper: ConformanceTamper) {
        *self.conformance_tamper.lock().unwrap() = Some(tamper);
    }
    pub(crate) fn inject_settlement_fault(&self, fault: SettlementFault) {
        *self.settlement_fault.lock().unwrap() = Some(fault);
    }
    pub(crate) fn settlement_dispositions(&self) -> Vec<DeliveryDisposition> {
        self.queues
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, queue)| queue.0.lock().unwrap().settlement_dispositions.clone())
            .collect()
    }

    pub(crate) fn set_foreign_settlement_behavior(&mut self, behavior: ForeignSettlementBehavior) {
        self.foreign_settlement_behavior = behavior;
        self.foreign_settlement_attempted.store(false);
    }
    pub(crate) fn inject_gap(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            queue.0.lock().unwrap().gaps += 1;
            queue.1.notify_one();
        }
    }

    fn first_queue(&self) -> Arc<(Mutex<QueueState>, Condvar)> {
        self.queues.lock().unwrap()[0].1.clone()
    }

    pub(crate) fn wait_until_receive_is_blocked(&self) {
        let queue = self.first_queue();
        let (lock, ready) = &*queue;
        let mut state = lock.lock().unwrap();
        while state.receive_waiters == 0 {
            state = ready.wait(state).unwrap();
        }
    }

    pub(crate) fn wake_receivers_spuriously(&self) {
        let queue = self.first_queue();
        queue.1.notify_all();
    }

    pub(crate) fn wait_until_spurious_wake_is_observed(&self) {
        let queue = self.first_queue();
        let (lock, ready) = &*queue;
        let mut state = lock.lock().unwrap();
        while state.wake_observations == 0 {
            state = ready.wait(state).unwrap();
        }
    }
}

// The test payload is a scalar; reconstructing avoids imposing Clone on the SPI
// message.
fn message_for_copy(_: &InboundMessage) -> InboundMessage {
    inbound_message(None)
}

fn inbound_from_outbound(
    message: &OutboundMessage,
    subscription_id: Id,
    settlement: SettlementCapabilities,
    tamper: Option<ConformanceTamper>,
) -> InboundMessage {
    let payload = match (message.payload(), tamper) {
        (TransportPayload::Native(_), Some(ConformanceTamper::NativeValue)) => TransportPayload::Native(Arc::new(1_u8)),
        (TransportPayload::Encoded(value), Some(ConformanceTamper::EncodedBytes)) => {
            TransportPayload::Encoded(EncodedPayload::new(
                Arc::from(&b"tampered"[..]),
                value.content_type().clone(),
                value.schema_id().cloned(),
            ))
        }
        (TransportPayload::Encoded(value), Some(ConformanceTamper::ContentType)) => {
            TransportPayload::Encoded(EncodedPayload::new(
                Arc::from(value.bytes()),
                qubit_event_bus::model::ContentType::TEXT_PLAIN,
                value.schema_id().cloned(),
            ))
        }
        (TransportPayload::Encoded(value), Some(ConformanceTamper::Schema)) => {
            TransportPayload::Encoded(EncodedPayload::new(
                Arc::from(value.bytes()),
                value.content_type().clone(),
                Some(qubit_event_bus::model::SchemaId::new("tampered").unwrap()),
            ))
        }
        (TransportPayload::Native(value), _) => TransportPayload::Native(value.clone()),
        (TransportPayload::Encoded(value), _) => TransportPayload::Encoded(EncodedPayload::new(
            Arc::from(value.bytes()),
            value.content_type().clone(),
            value.schema_id().cloned(),
        )),
        _ => panic!("fake provider received an unknown transport payload variant"),
    };
    let token = (!matches!(settlement, SettlementCapabilities::None)
        && !matches!(tamper, Some(ConformanceTamper::NoSettlement)))
    .then(|| SettlementToken::new(subscription_id, message.id().as_str().to_owned()));
    InboundMessage::new(
        if matches!(tamper, Some(ConformanceTamper::Topic)) {
            TopicAddress::new("wrong.topic").unwrap()
        } else {
            message.topic().clone()
        },
        if matches!(tamper, Some(ConformanceTamper::EventId)) {
            EventId::new("wrong-event").unwrap()
        } else {
            message.id().clone()
        },
        if matches!(tamper, Some(ConformanceTamper::Timestamp)) {
            SystemTime::UNIX_EPOCH
        } else {
            message.timestamp()
        },
        if matches!(tamper, Some(ConformanceTamper::Headers)) {
            Default::default()
        } else {
            message.headers().clone()
        },
        if matches!(tamper, Some(ConformanceTamper::OrderingKey)) {
            None
        } else {
            message.ordering_key().cloned()
        },
        payload,
        token,
        ProviderMessageMetadata::default(),
    )
}

impl EventBusSpi for FakeEventBusSpi {
    fn capabilities(&self) -> EventBusCapabilities {
        self.capabilities_calls.fetch_add(1);
        self.capabilities
    }

    fn publish(&self, message: OutboundMessage) -> Result<PublishAcknowledgement, SpiError> {
        self.calls.lock().unwrap().push("publish");
        if take(&mut *self.fail_next_publish.lock().unwrap()) {
            return Err(spi_error("publish"));
        }
        let queues = self.queues.lock().unwrap().clone();
        for (subscription_id, queue) in queues {
            let (lock, ready) = &*queue;
            let mut state = lock.lock().unwrap();
            if state.topic.as_ref() != Some(message.topic()) {
                continue;
            }
            state.messages.push_back(inbound_from_outbound(
                &message,
                subscription_id,
                self.capabilities.settlement(),
                take(&mut *self.conformance_tamper.lock().unwrap()),
            ));
            ready.notify_one();
        }
        Ok(PublishAcknowledgement::Accepted {
            provider_message_id: None,
            metadata: Default::default(),
        })
    }

    fn subscribe(&self, request: SpiSubscriptionRequest) -> Result<Box<dyn EventSubscriptionSpi>, SpiError> {
        self.calls.lock().unwrap().push("subscribe");
        let queue = Arc::new((
            Mutex::new(QueueState {
                topic: Some(request.topic().clone()),
                settlement_fault: *self.settlement_fault.lock().unwrap(),
                ..QueueState::default()
            }),
            Condvar::new(),
        ));
        self.queues
            .lock()
            .unwrap()
            .push((request.subscription_id(), queue.clone()));
        Ok(Box::new(FakeEventSubscriptionSpi {
            id: request.subscription_id(),
            settlement: self.capabilities.settlement(),
            foreign_settlement_behavior: self.foreign_settlement_behavior,
            foreign_settlement_attempted: self.foreign_settlement_attempted.clone(),
            queue,
            calls: self.calls.clone(),
        }))
    }

    fn shutdown(&self, _: ShutdownMode) -> Result<ShutdownOutcome, SpiError> {
        self.calls.lock().unwrap().push("shutdown");
        let mut n = self.shutdown_transitions.lock().unwrap();
        if *n == 0 {
            *n = 1;
        }
        Ok(ShutdownOutcome::Complete)
    }
}

pub(crate) struct FakeEventSubscriptionSpi {
    id: Id,
    settlement: SettlementCapabilities,
    foreign_settlement_behavior: ForeignSettlementBehavior,
    foreign_settlement_attempted: Arc<AtomicBool>,
    queue: Arc<(Mutex<QueueState>, Condvar)>,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl FakeEventSubscriptionSpi {
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn settlement_count(&self) -> usize {
        self.queue.0.lock().unwrap().settled.len()
    }
    #[allow(dead_code)]
    pub(crate) fn fail_next_receive(&self) {
        self.queue.0.lock().unwrap().fail_next_receive = true;
    }
    #[allow(dead_code)]
    pub(crate) fn inject_gap(&self) {
        self.queue.0.lock().unwrap().gaps += 1;
        self.queue.1.notify_one();
    }
}

impl EventSubscriptionSpi for FakeEventSubscriptionSpi {
    fn receive(&mut self, timeout: Duration) -> Result<ReceiveOutcome, SpiError> {
        self.calls.lock().unwrap().push("receive");
        let (lock, ready) = &*self.queue;
        let mut state = lock.lock().unwrap();
        if take(&mut state.fail_next_receive) {
            return Err(spi_error("receive"));
        }
        let started = Instant::now();
        while state.messages.is_empty() && state.gaps == 0 && !state.closed && !timeout.is_zero() {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            state.receive_waiters += 1;
            ready.notify_all();
            let (next, _) = ready.wait_timeout(state, remaining).unwrap();
            state = next;
            state.receive_waiters -= 1;
            state.wake_observations += 1;
            ready.notify_all();
        }
        if let Some(message) = state.messages.pop_front() {
            return Ok(ReceiveOutcome::Message(message));
        }
        if state.gaps > 0 {
            state.gaps -= 1;
            return Ok(ReceiveOutcome::Gap(DeliveryGap::new("fake gap", Some(1))));
        }
        if state.closed {
            return Ok(ReceiveOutcome::Closed);
        }
        Ok(ReceiveOutcome::TimedOut)
    }
    fn settle(&mut self, token: &SettlementToken, disposition: DeliveryDisposition) -> Result<(), SpiError> {
        self.calls.lock().unwrap().push("settle");
        if !token.belongs_to(self.id) {
            self.foreign_settlement_attempted.store(true);
            return match self.foreign_settlement_behavior {
                ForeignSettlementBehavior::Accept => Ok(()),
                ForeignSettlementBehavior::WrongError => Err(spi_error("settle")),
                ForeignSettlementBehavior::Reject | ForeignSettlementBehavior::CorruptOwner => {
                    Err(foreign_settlement_error())
                }
            };
        }
        if matches!(
            self.foreign_settlement_behavior,
            ForeignSettlementBehavior::CorruptOwner
        ) && self.foreign_settlement_attempted.load()
        {
            return Err(spi_error("settle"));
        }
        if matches!(self.settlement, SettlementCapabilities::None) {
            return Err(spi_error("settle"));
        }
        let key = settlement_token_key(token);
        let mut state = self.queue.0.lock().unwrap();
        let index = disposition_index(disposition);
        state.disposition_calls[index] += 1;
        match state.settlement_fault {
            Some(SettlementFault::FirstFails(target))
                if target == disposition && state.disposition_calls[index] == 1 =>
            {
                return Err(spi_error("settle"));
            }
            Some(SettlementFault::RepeatFails(target))
                if target == disposition && state.disposition_calls[index] == 2 =>
            {
                return Err(spi_error("settle"));
            }
            Some(SettlementFault::AcceptsConflict(target))
                if target != disposition && state.settled.get(&key) == Some(&target) =>
            {
                return Ok(());
            }
            _ => (),
        }
        match state.settled.get(&key) {
            Some(previous) if *previous == disposition => Ok(()),
            Some(_) => Err(conflicting_settlement_error()),
            None => {
                state.settled.insert(key, disposition);
                state.settlement_dispositions.push(disposition);
                Ok(())
            }
        }
    }
    fn close(&mut self) -> Result<(), SpiError> {
        self.calls.lock().unwrap().push("close");
        let mut state = self.queue.0.lock().unwrap();
        state.closed = true;
        state.messages.clear();
        state.in_flight = None;
        drop(state);
        self.queue.1.notify_all();
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct FakeAsyncEventBusSpi {
    capabilities: EventBusCapabilities,
    capabilities_panics: Arc<AtomicBool>,
    capabilities_calls: Arc<AtomicUsize>,
    subscribe_panics: Arc<AtomicBool>,
    shutdown_panics: Arc<AtomicBool>,
    close_panics: Arc<AtomicBool>,
    fail_close_calls: Arc<AtomicBool>,
    settle_panics: Arc<AtomicBool>,
    queues: Arc<Mutex<Vec<(Id, AsyncQueue)>>>,
    shutdown_transitions: Arc<Mutex<usize>>,
    calls: Arc<Mutex<Vec<&'static str>>>,
    fail_next_publish: Arc<Mutex<bool>>,
    drop_panic_publish_error: Arc<Mutex<Option<Arc<AtomicUsize>>>>,
    publish_paused: Arc<AtomicBool>,
    publish_wakers: Arc<Mutex<Vec<Waker>>>,
    unconfirmed_next_publish: Arc<Mutex<bool>>,
    conformance_tamper: Arc<Mutex<Option<ConformanceTamper>>>,
    foreign_settlement_behavior: ForeignSettlementBehavior,
    foreign_settlement_attempted: Arc<AtomicBool>,
    settlement_fault: Arc<Mutex<Option<SettlementFault>>>,
    subscribe_paused: Arc<AtomicBool>,
    subscribe_wakers: Arc<Mutex<Vec<Waker>>>,
    close_paused: Arc<AtomicBool>,
    pause_first_close_call: Arc<AtomicBool>,
    close_wakers: Arc<Mutex<HashMap<Id, Waker>>>,
    close_released: Arc<Mutex<HashSet<Id>>>,
    close_calls: Arc<AtomicUsize>,
    close_polls: Arc<AtomicUsize>,
    completed_close_calls: Arc<AtomicUsize>,
    active_close_calls: Arc<AtomicUsize>,
    max_concurrent_close_calls: Arc<AtomicUsize>,
    shutdown_paused: Arc<AtomicBool>,
    shutdown_wakers: Arc<Mutex<Vec<Waker>>>,
    receiver_drop_recoveries: Arc<AtomicUsize>,
    close_poll_hook: ClosePollHook,
    receiver_drop_hook: ClosePollHook,
}

impl FakeAsyncEventBusSpi {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::with_capabilities(full_capabilities())
    }

    #[must_use]
    pub(crate) fn with_capabilities(capabilities: EventBusCapabilities) -> Self {
        Self {
            capabilities,
            capabilities_panics: Arc::new(AtomicBool::new(false)),
            capabilities_calls: Arc::new(AtomicUsize::new(0)),
            subscribe_panics: Arc::new(AtomicBool::new(false)),
            shutdown_panics: Arc::new(AtomicBool::new(false)),
            close_panics: Arc::new(AtomicBool::new(false)),
            fail_close_calls: Arc::new(AtomicBool::new(false)),
            settle_panics: Arc::new(AtomicBool::new(false)),
            queues: Arc::default(),
            shutdown_transitions: Arc::default(),
            calls: Arc::default(),
            fail_next_publish: Arc::default(),
            drop_panic_publish_error: Arc::default(),
            publish_paused: Arc::new(AtomicBool::new(false)),
            publish_wakers: Arc::default(),
            unconfirmed_next_publish: Arc::default(),
            conformance_tamper: Arc::default(),
            foreign_settlement_behavior: ForeignSettlementBehavior::default(),
            foreign_settlement_attempted: Arc::default(),
            settlement_fault: Arc::default(),
            subscribe_paused: Arc::default(),
            subscribe_wakers: Arc::default(),
            close_paused: Arc::default(),
            pause_first_close_call: Arc::default(),
            close_wakers: Arc::default(),
            close_released: Arc::default(),
            close_calls: Arc::default(),
            close_polls: Arc::default(),
            completed_close_calls: Arc::default(),
            active_close_calls: Arc::default(),
            max_concurrent_close_calls: Arc::default(),
            shutdown_paused: Arc::default(),
            shutdown_wakers: Arc::default(),
            receiver_drop_recoveries: Arc::default(),
            close_poll_hook: Arc::default(),
            receiver_drop_hook: Arc::default(),
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn capabilities_calls(&self) -> usize {
        self.capabilities_calls.load()
    }
    #[must_use]
    pub(crate) fn shutdown_transition_count(&self) -> usize {
        *self.shutdown_transitions.lock().unwrap()
    }
    pub(crate) fn operation_log(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }
    #[must_use]
    pub(crate) fn close_call_count(&self) -> usize {
        self.close_calls.load()
    }
    #[must_use]
    pub(crate) fn close_poll_count(&self) -> usize {
        self.close_polls.load()
    }
    #[must_use]
    pub(crate) fn completed_close_call_count(&self) -> usize {
        self.completed_close_calls.load()
    }
    #[must_use]
    pub(crate) fn max_concurrent_close_calls(&self) -> usize {
        self.max_concurrent_close_calls.load()
    }
    #[must_use]
    pub(crate) fn settlement_count(&self) -> usize {
        self.queues
            .lock()
            .unwrap()
            .iter()
            .map(|(_, queue)| queue.lock().unwrap().settled.len())
            .sum()
    }
    #[must_use]
    #[inline]
    pub(crate) fn receiver_drop_recoveries(&self) -> usize {
        self.receiver_drop_recoveries.load()
    }

    pub(crate) fn close_receiver(&self, id: Id) {
        let queue = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .find(|(subscription_id, _)| *subscription_id == id)
            .map(|(_, queue)| queue.clone())
            .expect("subscription queue");
        let mut state = queue.lock().unwrap();
        state.closed = true;
        for waker in state.wakers.drain(..) {
            waker.wake();
        }
    }

    pub(crate) fn settlement_dispositions(&self) -> Vec<DeliveryDisposition> {
        self.queues
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, queue)| queue.lock().unwrap().settlement_dispositions.clone())
            .collect()
    }

    pub(crate) fn disposition(&self, receiver_id: Id, token: &str) -> Option<DeliveryDisposition> {
        self.queues
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| *id == receiver_id)
            .and_then(|(_, queue)| queue.lock().unwrap().settled.get(token).copied())
    }

    pub(crate) fn gate_reject(&self, receiver_id: Id, token: &str) -> Arc<SettlementGate> {
        let queue = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| *id == receiver_id)
            .map(|(_, queue)| queue.clone())
            .expect("source receiver queue");
        let gate = Arc::new(SettlementGate::default());
        queue.lock().unwrap().reject_gate = Some((token.to_owned(), gate.clone()));
        gate
    }

    pub(crate) fn panic_on_capabilities(&self) {
        self.capabilities_panics.store(true);
    }
    pub(crate) fn panic_on_subscribe_call(&self) {
        self.subscribe_panics.store(true);
    }
    pub(crate) fn panic_on_shutdown_call(&self) {
        self.shutdown_panics.store(true);
    }
    pub(crate) fn panic_on_close_call(&self) {
        self.close_panics.store(true);
    }
    pub(crate) fn fail_next_close(&self) {
        self.fail_close_calls.store(true);
    }
    pub(crate) fn panic_on_settle_call(&self) {
        self.settle_panics.store(true);
    }
    pub(crate) fn fail_next_publish(&self) {
        *self.fail_next_publish.lock().unwrap() = true;
    }
    pub(crate) fn fail_next_publish_with_drop_panic(&self, drops: Arc<AtomicUsize>) {
        *self.drop_panic_publish_error.lock().unwrap() = Some(drops);
        *self.fail_next_publish.lock().unwrap() = true;
    }
    pub(crate) fn pause_publishes(&self) {
        self.publish_paused.store(true);
    }
    pub(crate) fn release_publishes(&self) {
        self.publish_paused.store(false);
        for waker in self.publish_wakers.lock().unwrap().drain(..) {
            waker.wake();
        }
    }
    pub(crate) fn unconfirm_next_publish(&self) {
        *self.unconfirmed_next_publish.lock().unwrap() = true;
    }
    pub(crate) fn tamper_conformance_message(&self, tamper: ConformanceTamper) {
        *self.conformance_tamper.lock().unwrap() = Some(tamper);
    }
    pub(crate) fn inject_settlement_fault(&self, fault: SettlementFault) {
        *self.settlement_fault.lock().unwrap() = Some(fault);
    }
    pub(crate) fn set_foreign_settlement_behavior(&mut self, behavior: ForeignSettlementBehavior) {
        self.foreign_settlement_behavior = behavior;
        self.foreign_settlement_attempted.store(false);
    }
    /// Fails an already polled receive future through its shared queue state.
    pub(crate) fn fail_next_receive(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            let mut state = queue.lock().unwrap();
            state.fail_next_receive = true;
            for waker in state.wakers.drain(..) {
                waker.wake();
            }
        }
    }
    pub(crate) fn panic_next_receive(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            queue.lock().unwrap().panic_next_receive = true;
        }
    }
    pub(crate) fn enqueue(&self, message: InboundMessage) {
        if let Some((_, queue)) = self.queues.lock().unwrap().first() {
            let mut state = queue.lock().unwrap();
            state.messages.push_back(message);
            for waker in state.wakers.drain(..) {
                waker.wake();
            }
        }
    }
    pub(crate) fn fail_next_settle(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            queue.lock().unwrap().fail_next_settle = true;
        }
    }

    pub(crate) fn fail_all_settles(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            queue.lock().unwrap().fail_settle_always = true;
        }
    }

    pub(crate) fn pause_next_settle(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            queue.lock().unwrap().pause_next_settle = true;
        }
    }
    pub(crate) fn pause_subscribe(&self) {
        self.subscribe_paused.store(true);
    }
    pub(crate) fn release_subscribe(&self) {
        self.subscribe_paused.store(false);
        for waker in take(&mut *self.subscribe_wakers.lock().unwrap()) {
            waker.wake();
        }
    }
    pub(crate) fn pause_close(&self) {
        self.close_paused.store(true);
    }
    pub(crate) fn on_next_close_poll(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self.close_poll_hook.lock().unwrap() = Some(Arc::new(hook));
    }
    pub(crate) fn on_receiver_drop(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self.receiver_drop_hook.lock().unwrap() = Some(Arc::new(hook));
    }
    pub(crate) fn pause_first_close_call(&self) {
        self.pause_first_close_call.store(true);
    }
    pub(crate) fn release_close(&self) {
        self.close_paused.store(false);
        for (_, waker) in take(&mut *self.close_wakers.lock().unwrap()) {
            waker.wake();
        }
    }
    pub(crate) fn release_one_close(&self) -> bool {
        let next = {
            let mut waiters = self.close_wakers.lock().unwrap();
            let Some(id) = waiters.keys().next().copied() else {
                return false;
            };
            let waker = waiters.remove(&id).expect("selected close waker");
            self.close_released.lock().unwrap().insert(id);
            (id, waker)
        };
        next.1.wake();
        true
    }
    /// Makes provider shutdown remain pending after recording its state change.
    pub(crate) fn pause_shutdown(&self) {
        self.shutdown_paused.store(true);
    }
    /// Wakes provider shutdown calls paused by [`Self::pause_shutdown`].
    pub(crate) fn release_shutdown(&self) {
        self.shutdown_paused.store(false);
        for waker in take(&mut *self.shutdown_wakers.lock().unwrap()) {
            waker.wake();
        }
    }
    pub(crate) fn inject_gap(&self) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            let mut s = queue.lock().unwrap();
            s.gaps += 1;
            for w in s.wakers.drain(..) {
                w.wake();
            }
        }
    }

    pub(crate) fn advance_time(&self, by: Duration) {
        for (_, queue) in self.queues.lock().unwrap().iter() {
            let mut state = queue.lock().unwrap();
            state.manual_time += by;
            for waker in state.wakers.drain(..) {
                waker.wake();
            }
        }
    }
}

impl AsyncEventBusSpi for FakeAsyncEventBusSpi {
    fn capabilities(&self) -> EventBusCapabilities {
        self.capabilities_calls.fetch_add(1);
        assert!(!self.capabilities_panics.load(), "capabilities panic requested by test");
        self.capabilities
    }
    fn publish<'a>(&'a self, message: OutboundMessage) -> SpiFuture<'a, Result<PublishAcknowledgement, SpiError>> {
        self.calls.lock().unwrap().push("publish");
        if take(&mut *self.fail_next_publish.lock().unwrap()) {
            let drop_panic_error = self.drop_panic_publish_error.lock().unwrap().take();
            let paused = self.publish_paused.clone();
            let wakers = self.publish_wakers.clone();
            return Box::pin(async move {
                poll_fn(|context| {
                    if !paused.load() {
                        return Poll::Ready(());
                    }
                    let mut waiters = wakers.lock().unwrap();
                    if !waiters.iter().any(|waker| waker.will_wake(context.waker())) {
                        waiters.push(context.waker().clone());
                    }
                    Poll::Pending
                })
                .await;
                if let Some(drops) = drop_panic_error {
                    Err(SpiError::Publish {
                        provider_id: "fake".into(),
                        resource: None,
                        kind: "fake_failure",
                        retryable: Some(false),
                        effect: PublishEffect::NotAccepted,
                        source: Box::new(DropPanicPublishError(drops)),
                    })
                } else {
                    Err(spi_error("publish"))
                }
            });
        }
        let unconfirmed = take(&mut *self.unconfirmed_next_publish.lock().unwrap());
        for (subscription_id, queue) in self.queues.lock().unwrap().clone() {
            let mut state = queue.lock().unwrap();
            if state.topic.as_ref() != Some(message.topic()) {
                continue;
            }
            state.messages.push_back(inbound_from_outbound(
                &message,
                subscription_id,
                self.capabilities.settlement(),
                take(&mut *self.conformance_tamper.lock().unwrap()),
            ));
            for waker in state.wakers.drain(..) {
                waker.wake();
            }
        }
        Box::pin(async move {
            if unconfirmed {
                Ok(PublishAcknowledgement::SentUnconfirmed)
            } else {
                Ok(PublishAcknowledgement::Accepted {
                    provider_message_id: None,
                    metadata: Default::default(),
                })
            }
        })
    }
    fn subscribe<'a>(
        &'a self,
        request: SpiSubscriptionRequest,
    ) -> SpiFuture<'a, Result<Box<dyn AsyncEventSubscriptionSpi>, SpiError>> {
        self.calls.lock().unwrap().push("subscribe");
        if self.subscribe_panics.swap(false) {
            panic!("fake async subscribe call panic");
        }
        let paused = self.subscribe_paused.clone();
        let wakers = self.subscribe_wakers.clone();
        let settlement_fault = *self.settlement_fault.lock().unwrap();
        Box::pin(async move {
            poll_fn(|cx| {
                if !paused.load() {
                    return Poll::Ready(());
                }
                let mut waiters = wakers.lock().unwrap();
                if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
                    waiters.push(cx.waker().clone());
                }
                Poll::Pending
            })
            .await;
            let queue = Arc::new(Mutex::new(QueueState {
                topic: Some(request.topic().clone()),
                settlement_fault,
                ..QueueState::default()
            }));
            self.queues
                .lock()
                .unwrap()
                .push((request.subscription_id(), queue.clone()));
            Ok(Box::new(FakeAsyncEventSubscriptionSpi {
                id: request.subscription_id(),
                settlement: self.capabilities.settlement(),
                foreign_settlement_behavior: self.foreign_settlement_behavior,
                foreign_settlement_attempted: self.foreign_settlement_attempted.clone(),
                queue,
                calls: self.calls.clone(),
                close_paused: self.close_paused.clone(),
                pause_first_close_call: self.pause_first_close_call.clone(),
                close_wakers: self.close_wakers.clone(),
                close_released: self.close_released.clone(),
                close_calls: self.close_calls.clone(),
                close_polls: self.close_polls.clone(),
                completed_close_calls: self.completed_close_calls.clone(),
                active_close_calls: self.active_close_calls.clone(),
                max_concurrent_close_calls: self.max_concurrent_close_calls.clone(),
                receiver_drop_recoveries: self.receiver_drop_recoveries.clone(),
                close_poll_hook: self.close_poll_hook.clone(),
                receiver_drop_hook: self.receiver_drop_hook.clone(),
                close_panics: self.close_panics.clone(),
                fail_close_calls: self.fail_close_calls.clone(),
                settle_panics: self.settle_panics.clone(),
            }) as Box<dyn AsyncEventSubscriptionSpi>)
        })
    }
    fn shutdown<'a>(&'a self, _: ShutdownMode) -> SpiFuture<'a, Result<ShutdownOutcome, SpiError>> {
        self.calls.lock().unwrap().push("shutdown");
        if self.shutdown_panics.swap(false) {
            panic!("fake async shutdown call panic");
        }
        let mut n = self.shutdown_transitions.lock().unwrap();
        if *n == 0 {
            *n = 1;
        }
        drop(n);
        let paused = self.shutdown_paused.clone();
        let wakers = self.shutdown_wakers.clone();
        Box::pin(async move {
            poll_fn(|cx| {
                if !paused.load() {
                    return Poll::Ready(());
                }
                let mut waiters = wakers.lock().unwrap();
                if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
                    waiters.push(cx.waker().clone());
                }
                Poll::Pending
            })
            .await;
            Ok(ShutdownOutcome::Complete)
        })
    }
}

struct FakeAsyncEventSubscriptionSpi {
    id: Id,
    settlement: SettlementCapabilities,
    foreign_settlement_behavior: ForeignSettlementBehavior,
    foreign_settlement_attempted: Arc<AtomicBool>,
    queue: Arc<Mutex<QueueState>>,
    calls: Arc<Mutex<Vec<&'static str>>>,
    close_paused: Arc<AtomicBool>,
    pause_first_close_call: Arc<AtomicBool>,
    close_wakers: Arc<Mutex<HashMap<Id, Waker>>>,
    close_released: Arc<Mutex<HashSet<Id>>>,
    close_calls: Arc<AtomicUsize>,
    close_polls: Arc<AtomicUsize>,
    completed_close_calls: Arc<AtomicUsize>,
    active_close_calls: Arc<AtomicUsize>,
    max_concurrent_close_calls: Arc<AtomicUsize>,
    receiver_drop_recoveries: Arc<AtomicUsize>,
    close_poll_hook: ClosePollHook,
    receiver_drop_hook: ClosePollHook,
    close_panics: Arc<AtomicBool>,
    fail_close_calls: Arc<AtomicBool>,
    settle_panics: Arc<AtomicBool>,
}

impl Drop for FakeAsyncEventSubscriptionSpi {
    fn drop(&mut self) {
        let mut state = self.queue.lock().unwrap();
        self.receiver_drop_recoveries.fetch_add(state.unsettled);
        state.unsettled = 0;
        drop(state);
        let hook = self.receiver_drop_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl FakeAsyncEventSubscriptionSpi {
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn settlement_count(&self) -> usize {
        self.queue.lock().unwrap().settled.len()
    }
    #[allow(dead_code)]
    pub(crate) fn inject_gap(&self) {
        let mut s = self.queue.lock().unwrap();
        s.gaps += 1;
        for w in s.wakers.drain(..) {
            w.wake();
        }
    }
    #[allow(dead_code)]
    pub(crate) fn fail_next_receive(&self) {
        self.queue.lock().unwrap().fail_next_receive = true;
    }
}

impl AsyncEventSubscriptionSpi for FakeAsyncEventSubscriptionSpi {
    fn receive<'a>(&'a mut self, timeout: Duration) -> SpiFuture<'a, Result<ReceiveOutcome, SpiError>> {
        self.calls.lock().unwrap().push("receive");
        if take(&mut self.queue.lock().unwrap().panic_next_receive) {
            return Box::pin(async {
                panic!("fake async receive poll panic");
                #[allow(unreachable_code)]
                Ok(ReceiveOutcome::TimedOut)
            });
        }
        Box::pin(ReceiveFuture {
            queue: self.queue.clone(),
            timeout,
            deadline: None,
        })
    }
    fn settle<'a>(
        &'a mut self,
        token: &SettlementToken,
        disposition: DeliveryDisposition,
    ) -> SpiFuture<'a, Result<(), SpiError>> {
        self.calls.lock().unwrap().push("settle");
        if self.settle_panics.swap(false) {
            panic!("fake async settle call panic");
        }
        if take(&mut self.queue.lock().unwrap().pause_next_settle) {
            return Box::pin(async {
                pending::<()>().await;
                Ok(())
            });
        }
        let result = if !token.belongs_to(self.id) {
            self.foreign_settlement_attempted.store(true);
            match self.foreign_settlement_behavior {
                ForeignSettlementBehavior::Accept => Ok(()),
                ForeignSettlementBehavior::WrongError => Err(spi_error("settle")),
                ForeignSettlementBehavior::Reject | ForeignSettlementBehavior::CorruptOwner => {
                    Err(foreign_settlement_error())
                }
            }
        } else if (matches!(
            self.foreign_settlement_behavior,
            ForeignSettlementBehavior::CorruptOwner
        ) && self.foreign_settlement_attempted.load())
            || matches!(self.settlement, SettlementCapabilities::None)
        {
            Err(spi_error("settle"))
        } else {
            let key = settlement_token_key(token);
            let gate = self
                .queue
                .lock()
                .unwrap()
                .reject_gate
                .as_ref()
                .filter(|(gated_token, _)| *gated_token == key && disposition == DeliveryDisposition::Reject)
                .map(|(_, gate)| gate.clone());
            if let Some(gate) = gate {
                gate.wait();
            }
            let mut state = self.queue.lock().unwrap();
            let should_fail = state.fail_settle_always || take(&mut state.fail_next_settle);
            drop(state);
            if should_fail {
                let permanent = self.queue.lock().unwrap().fail_settle_always;
                return Box::pin(async move {
                    let mut error = spi_error("settle");
                    if !permanent && let SpiError::Operation { retryable, .. } = &mut error {
                        *retryable = Some(true);
                    }
                    Err(error)
                });
            }
            let key = settlement_token_key(token);
            let mut state = self.queue.lock().unwrap();
            let index = disposition_index(disposition);
            state.disposition_calls[index] += 1;
            match state.settlement_fault {
                Some(SettlementFault::FirstFails(target))
                    if target == disposition && state.disposition_calls[index] == 1 =>
                {
                    Err(spi_error("settle"))
                }
                Some(SettlementFault::RepeatFails(target))
                    if target == disposition && state.disposition_calls[index] == 2 =>
                {
                    Err(spi_error("settle"))
                }
                Some(SettlementFault::AcceptsConflict(target))
                    if target != disposition && state.settled.get(&key) == Some(&target) =>
                {
                    Ok(())
                }
                _ => match state.settled.get(&key) {
                    Some(previous) if *previous == disposition => Ok(()),
                    Some(_) => Err(conflicting_settlement_error()),
                    None => {
                        state.settled.insert(key, disposition);
                        state.settlement_dispositions.push(disposition);
                        state.unsettled = state.unsettled.saturating_sub(1);
                        Ok(())
                    }
                },
            }
        };
        Box::pin(async move { result })
    }
    fn close<'a>(&'a mut self) -> SpiFuture<'a, Result<(), SpiError>> {
        self.calls.lock().unwrap().push("close");
        self.close_calls.fetch_add(1);
        if let Some(hook) = self.close_poll_hook.lock().unwrap().take() {
            hook();
        }
        if self.close_panics.swap(false) {
            panic!("fake async close call panic");
        }
        let queue = self.queue.clone();
        let id = self.id;
        let paused = self.close_paused.clone();
        let pause_first = self.pause_first_close_call.swap(false);
        let wakers = self.close_wakers.clone();
        let released = self.close_released.clone();
        let close_polls = self.close_polls.clone();
        let completed_close_calls = self.completed_close_calls.clone();
        let fail_close = self.fail_close_calls.swap(false);
        let active_close_calls = self.active_close_calls.clone();
        let max_concurrent_close_calls = self.max_concurrent_close_calls.clone();
        Box::pin(async move {
            struct ActiveClose(Arc<AtomicUsize>);

            impl Drop for ActiveClose {
                fn drop(&mut self) {
                    self.0.fetch_sub(1);
                }
            }

            let active = active_close_calls.fetch_add(1) + 1;
            max_concurrent_close_calls.fetch_max(active);
            let _active = ActiveClose(active_close_calls);
            {
                let mut state = queue.lock().unwrap();
                state.closed = true;
            }
            poll_fn(|context| {
                close_polls.fetch_add(1);
                if !pause_first && (!paused.load() || released.lock().unwrap().contains(&id)) {
                    return Poll::Ready(());
                }
                let mut waiters = wakers.lock().unwrap();
                waiters.entry(id).or_insert_with(|| context.waker().clone());
                Poll::Pending
            })
            .await;
            let mut state = queue.lock().unwrap();
            state.closed = true;
            state.messages.clear();
            state.in_flight = None;
            for waker in state.wakers.drain(..) {
                waker.wake();
            }
            completed_close_calls.fetch_add(1);
            if fail_close {
                return Err(spi_error("close"));
            }
            Ok(())
        })
    }
}

struct ReceiveFuture {
    queue: Arc<Mutex<QueueState>>,
    timeout: Duration,
    deadline: Option<Duration>,
}
impl Future for ReceiveFuture {
    type Output = Result<ReceiveOutcome, SpiError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let queue = this.queue.clone();
        let timeout = this.timeout;
        let result = {
            let mut state = queue.lock().unwrap();
            if take(&mut state.fail_next_receive) {
                Some(Err(spi_error("receive")))
            } else if let Some(message) = state.in_flight.take() {
                if message.settlement().is_some() {
                    state.unsettled += 1;
                }
                Some(Ok(ReceiveOutcome::Message(message)))
            } else if let Some(message) = state.messages.pop_front() {
                state.in_flight = Some(message);
                if !state.wakers.iter().any(|w| w.will_wake(cx.waker())) {
                    state.wakers.push(cx.waker().clone());
                }
                cx.waker().wake_by_ref();
                None
            } else if state.gaps > 0 {
                state.gaps -= 1;
                Some(Ok(ReceiveOutcome::Gap(DeliveryGap::new("fake gap", Some(1)))))
            } else if state.closed {
                Some(Ok(ReceiveOutcome::Closed))
            } else if timeout.is_zero() {
                Some(Ok(ReceiveOutcome::TimedOut))
            } else {
                let deadline = *this.deadline.get_or_insert(state.manual_time + timeout);
                if state.manual_time >= deadline {
                    Some(Ok(ReceiveOutcome::TimedOut))
                } else {
                    if !state.wakers.iter().any(|w| w.will_wake(cx.waker())) {
                        state.wakers.push(cx.waker().clone());
                    }
                    None
                }
            }
        };
        match result {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }
}
