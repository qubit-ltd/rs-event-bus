// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Contract tests for the built-in synchronous local SPI provider.

mod local;

mod local_provider_tests {
    mod local_event_bus_provider_tests;
}
mod support;

use std::any::TypeId;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::sync::mpsc;
use std::thread::spawn;
use std::time::Duration;
use std::time::SystemTime;

use qubit_atomic::atomic::primitive::AtomicUsize;
use qubit_event_bus::EventBus;
use qubit_event_bus::EventBusConfig;
use qubit_event_bus::EventBusFacadeConfig;
use qubit_event_bus::EventBusRegistry;
use qubit_event_bus::WaitOutcome;
use qubit_event_bus::error::LifecycleError;
use qubit_event_bus::error::SpiError;
use qubit_event_bus::facade::DeliverySchedulingConfig;
use qubit_event_bus::local::LocalEventBusConfig;
use qubit_event_bus::local::LocalEventBusProvider;
use qubit_event_bus::model::AdmissionStatus;
use qubit_event_bus::model::Delivery;
use qubit_event_bus::model::EventId;
use qubit_event_bus::model::Headers;
use qubit_event_bus::model::OrderingPolicy;
use qubit_event_bus::model::ProviderId;
use qubit_event_bus::model::ProviderOptions;
use qubit_event_bus::model::PublishAcknowledgement;
use qubit_event_bus::model::PublishRequest;
use qubit_event_bus::model::StartPosition;
use qubit_event_bus::model::SubscribeOptions;
use qubit_event_bus::model::SubscribeRequest;
use qubit_event_bus::model::SubscriberId;
use qubit_event_bus::model::SubscriptionDurability;
use qubit_event_bus::model::Topic;
use qubit_event_bus::pipeline::Diagnostic;
use qubit_event_bus::spi::DelayedDeliveryCapability;
use qubit_event_bus::spi::DeliveryDisposition;
use qubit_event_bus::spi::EventBusSpi;
use qubit_event_bus::spi::EventSubscriptionSpi;
use qubit_event_bus::spi::OrderingCapability;
use qubit_event_bus::spi::OrderingKey;
use qubit_event_bus::spi::OutboundMessage;
use qubit_event_bus::spi::ReceiveOutcome;
use qubit_event_bus::spi::SettlementToken;
use qubit_event_bus::spi::ShutdownMode;
use qubit_event_bus::spi::ShutdownOutcome;
use qubit_event_bus::spi::SpiSubscriptionRequest;
use qubit_event_bus::spi::TopicAddress;
use qubit_event_bus::spi::TransportPayload;
use qubit_id::Id;
use qubit_spi::ProviderSelection;
use qubit_spi::ServiceProvider;

fn provider() -> LocalEventBusProvider {
    LocalEventBusProvider
}

fn outbound(topic: &str, value: u32) -> OutboundMessage {
    outbound_with_delay(topic, value, None)
}

fn outbound_with_delay(topic: &str, value: u32, delay: Option<Duration>) -> OutboundMessage {
    OutboundMessage::new(
        TopicAddress::new(topic).unwrap(),
        EventId::new(format!("event-{value}")).unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        delay,
        TransportPayload::Native(Arc::new(value)),
    )
}

fn outbound_with_key_and_delay(topic: &str, value: u32, key: &str, delay: Option<Duration>) -> OutboundMessage {
    OutboundMessage::new(
        TopicAddress::new(topic).unwrap(),
        EventId::new(format!("event-{value}")).unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        Some(OrderingKey::new(key).unwrap()),
        delay,
        TransportPayload::Native(Arc::new(value)),
    )
}

fn request(id: u64, topic: &str) -> SpiSubscriptionRequest {
    request_with_payload_type(id, topic, TypeId::of::<u32>())
}

fn request_with_payload_type(id: u64, topic: &str, payload_type_id: TypeId) -> SpiSubscriptionRequest {
    SpiSubscriptionRequest::new(
        Id::new(id),
        TopicAddress::new(topic).unwrap(),
        SubscriberId::new(format!("subscriber-{id}")).unwrap(),
        None,
        SubscriptionDurability::Ephemeral,
        StartPosition::New,
        ProviderOptions::new(),
        payload_type_id,
    )
}

fn create(config: &LocalEventBusConfig) -> Arc<dyn EventBusSpi> {
    let config = EventBusConfig::default().with_provider_options(config.provider_options());
    provider().create_configured(&config).unwrap()
}

struct ReentrantShutdownPayload {
    spi: Weak<dyn EventBusSpi>,
    outcomes: Arc<Mutex<Vec<ShutdownOutcome>>>,
}

impl Drop for ReentrantShutdownPayload {
    fn drop(&mut self) {
        let spi = self.spi.upgrade().expect("SPI retained by the test");
        let outcome = spi.shutdown(ShutdownMode::Immediate).expect("reentrant shutdown");
        self.outcomes.lock().unwrap().push(outcome);
    }
}

struct BlockedDropPayload {
    entered: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl Drop for BlockedDropPayload {
    fn drop(&mut self) {
        self.entered.lock().unwrap().send(()).expect("test is waiting for drop");
        self.release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .expect("test releases payload drop");
    }
}

fn reentrant_shutdown_message(payload: Arc<ReentrantShutdownPayload>) -> OutboundMessage {
    OutboundMessage::new(
        TopicAddress::new("shutdown.reentrant").unwrap(),
        EventId::new("shutdown-reentrant").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(payload),
    )
}

#[test]
fn test_reentrant_shutdown_from_payload_drop() {
    let case = std::env::var("QUBIT_EVENT_BUS_ISOLATED_CASE").ok();
    if case.as_deref() != Some("payload-drop-shutdown") {
        support::isolated_process::run_case("test_reentrant_shutdown_from_payload_drop", "payload-drop-shutdown");
        return;
    }

    for (mode, expected) in [
        (ShutdownMode::Immediate, ShutdownOutcome::Complete),
        (
            ShutdownMode::Graceful {
                timeout: Duration::ZERO,
            },
            ShutdownOutcome::TimedOut,
        ),
    ] {
        let spi = create(&LocalEventBusConfig::default());
        let mut receiver = spi
            .subscribe(request_with_payload_type(
                1,
                "shutdown.reentrant",
                TypeId::of::<ReentrantShutdownPayload>(),
            ))
            .unwrap();
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let acknowledgement = spi
            .publish(reentrant_shutdown_message(Arc::new(ReentrantShutdownPayload {
                spi: Arc::downgrade(&spi),
                outcomes: outcomes.clone(),
            })))
            .unwrap();
        let PublishAcknowledgement::DestinationAdmissions(admissions) = acknowledgement else {
            panic!("local publish reports destination admissions");
        };
        assert_eq!(1, admissions.len());
        assert_eq!(&AdmissionStatus::Accepted, admissions[0].status());

        assert_eq!(expected, spi.shutdown(mode).unwrap());
        assert_eq!(vec![expected], *outcomes.lock().unwrap());
        assert_eq!(expected, spi.shutdown(ShutdownMode::Immediate).unwrap());
        assert!(matches!(
            receiver.receive(Duration::ZERO).unwrap(),
            ReceiveOutcome::Closed
        ));
    }
}

#[test]
fn test_reentrant_shutdown_cached_result_during_payload_drop() {
    let case = std::env::var("QUBIT_EVENT_BUS_ISOLATED_CASE").ok();
    if case.as_deref() != Some("blocked-payload-drop-shutdown") {
        support::isolated_process::run_case(
            "test_reentrant_shutdown_cached_result_during_payload_drop",
            "blocked-payload-drop-shutdown",
        );
        return;
    }

    let spi = create(&LocalEventBusConfig::default());
    let _receiver = spi
        .subscribe(request_with_payload_type(
            2,
            "shutdown.reentrant",
            TypeId::of::<BlockedDropPayload>(),
        ))
        .unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let acknowledgement = spi
        .publish(OutboundMessage::new(
            TopicAddress::new("shutdown.reentrant").unwrap(),
            EventId::new("shutdown-blocked-drop").unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            None,
            TransportPayload::Native(Arc::new(BlockedDropPayload {
                entered: Mutex::new(entered_tx),
                release: Mutex::new(release_rx),
            })),
        ))
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(admissions) = acknowledgement else {
        panic!("local publish reports destination admissions");
    };
    assert_eq!(1, admissions.len());
    assert_eq!(&AdmissionStatus::Accepted, admissions[0].status());

    let shutdown_spi = spi.clone();
    let first_shutdown = spawn(move || shutdown_spi.shutdown(ShutdownMode::Immediate));
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("first shutdown enters payload drop");
    assert_eq!(
        ShutdownOutcome::Complete,
        spi.shutdown(ShutdownMode::Immediate).unwrap()
    );
    release_tx.send(()).unwrap();
    assert_eq!(ShutdownOutcome::Complete, first_shutdown.join().unwrap().unwrap());
}

#[test]
fn test_facade_and_registry_local_entries_share_the_registered_provider_path() {
    let local = EventBus::local(LocalEventBusConfig::new().queue_capacity(8)).unwrap();
    let local_receipt = local
        .publish(PublishRequest::new(Topic::<u32>::new("local.events").unwrap(), 1).unwrap())
        .unwrap();
    assert_eq!("local", local_receipt.provider_id().as_str());
    let _ = local.shutdown(ShutdownMode::Immediate).unwrap();

    let registry = EventBusRegistry::with_local().unwrap();
    let config = EventBusConfig::default().with_selection(ProviderSelection::named("memory").unwrap());
    let from_registry = registry.create(&config).unwrap();
    let registry_receipt = from_registry
        .publish(PublishRequest::new(Topic::<u32>::new("local.events").unwrap(), 2).unwrap())
        .unwrap();
    assert_eq!("local", registry_receipt.provider_id().as_str());
    let _ = from_registry.shutdown(ShutdownMode::Immediate).unwrap();
}

#[test]
fn test_local_facade_delivers_owned_string_payload_without_a_clone_bound() {
    let bus = EventBus::local(LocalEventBusConfig::default()).unwrap();
    let topic = Topic::<String>::new("local.strings").unwrap();
    let (delivered_tx, delivered_rx) = mpsc::channel();
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("string-subscriber", topic.clone()).expect("valid subscriber ID"),
            move |delivery| delivered_tx.send(delivery.payload().to_owned()).unwrap(),
        )
        .unwrap();

    let _ = bus
        .publish(PublishRequest::new(topic, String::from("owned payload")).unwrap())
        .unwrap();
    assert_eq!(
        "owned payload",
        delivered_rx.recv_timeout(Duration::from_secs(2)).unwrap()
    );
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();
}

#[test]
fn test_local_facade_reports_rejected_admission_in_receipt_and_diagnostic() {
    let facade = EventBusFacadeConfig::new().with_delivery_scheduling(
        DeliverySchedulingConfig::new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        )
        .unwrap(),
    );
    let registry = EventBusRegistry::with_local().unwrap();
    let config = EventBusConfig::default()
        .with_provider_options(LocalEventBusConfig::new().queue_capacity(1).provider_options())
        .with_facade_config(facade);
    let bus = registry.create(&config).unwrap();
    let topic = Topic::<u32>::new("local.admission").unwrap();
    let (handler_entered_tx, handler_entered_rx) = mpsc::channel();
    let (handler_release_tx, handler_release_rx) = mpsc::channel();
    let handler_release_rx = Mutex::new(handler_release_rx);
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("blocked-subscriber", topic.clone()).expect("valid subscriber ID"),
            move |_| {
                handler_entered_tx.send(()).unwrap();
                handler_release_rx.lock().unwrap().recv().unwrap();
            },
        )
        .unwrap();
    let (diagnostic_tx, diagnostic_rx) = mpsc::channel();
    let _observer = bus.observe_diagnostics(move |diagnostic| {
        if let Diagnostic::AdmissionRejected {
            event_id,
            subscriber_id,
            reason,
            ..
        } = diagnostic
        {
            diagnostic_tx
                .send((event_id.clone(), subscriber_id.clone(), reason.clone()))
                .unwrap();
        }
    });

    let _ = bus.publish(PublishRequest::new(topic.clone(), 1).unwrap()).unwrap();
    handler_entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let rejected = (2..=8)
        .map(|value| bus.publish(PublishRequest::new(topic.clone(), value).unwrap()).unwrap())
        .find(|receipt| {
            matches!(receipt.acknowledgement(), PublishAcknowledgement::DestinationAdmissions(admissions)
            if admissions.iter().any(|admission| matches!(
                admission.status(),
                AdmissionStatus::Rejected(reason) if reason.as_ref() == "subscription queue is full"
            )))
        })
        .expect("bounded local/provider and facade buffers eventually reject a destination");
    let (event_id, subscriber_id, reason) = diagnostic_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(event_id, *rejected.input_event_id());
    assert_eq!(subscriber_id.as_str(), "blocked-subscriber");
    assert_eq!(reason.as_ref(), "subscription queue is full");

    handler_release_tx.send(()).unwrap();
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();
}

#[test]
fn test_local_provider_admits_only_matching_topic_subscriptions_and_reports_capacity_rejection() {
    let config = LocalEventBusConfig::new().queue_capacity(1);
    let spi = create(&config);
    let mut first = spi.subscribe(request(1, "orders.created")).unwrap();
    let _other_topic = spi.subscribe(request(2, "orders.cancelled")).unwrap();

    let first_admission = spi.publish(outbound("orders.created", 1)).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(first_admission) = first_admission else {
        panic!("local provider reports per-destination admission");
    };
    assert_eq!(1, first_admission.len());
    assert!(matches!(first_admission[0].status(), AdmissionStatus::Accepted));

    let second_admission = spi.publish(outbound("orders.created", 2)).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(second_admission) = second_admission else {
        panic!("local provider reports per-destination admission");
    };
    assert_eq!(1, second_admission.len());
    assert!(matches!(second_admission[0].status(), AdmissionStatus::Rejected(_)));
    assert!(matches!(
        first.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Message(_)
    ));

    let no_subscribers = spi.publish(outbound("orders.unknown", 3)).unwrap();
    assert!(
        matches!(no_subscribers, PublishAcknowledgement::DestinationAdmissions(destinations) if destinations.is_empty())
    );
}

#[test]
fn test_topic_routing_ignores_unrelated_subscriptions() {
    const TOPIC_COUNT: usize = 32;
    const TARGET_TOPIC: usize = 17;
    let spi = create(&LocalEventBusConfig::default());
    let mut subscriptions: Vec<(usize, Id, Box<dyn EventSubscriptionSpi>)> = Vec::new();
    for topic_index in 0..TOPIC_COUNT {
        let topic = format!("routing.topic.{topic_index}");
        for offset in (1..=2).rev() {
            let id_number = (topic_index * 2 + offset) as u64;
            let id = Id::new(id_number);
            subscriptions.push((topic_index, id, spi.subscribe(request(id_number, &topic)).unwrap()));
        }
    }

    let receipt = spi
        .publish(outbound(&format!("routing.topic.{TARGET_TOPIC}"), 42))
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(admissions) = receipt else {
        panic!("local provider returns destination admissions");
    };
    assert_eq!(2, admissions.len());
    assert_eq!(
        vec![
            Id::new((TARGET_TOPIC * 2 + 1) as u64),
            Id::new((TARGET_TOPIC * 2 + 2) as u64)
        ],
        admissions.iter().map(|item| item.subscription_id()).collect::<Vec<_>>()
    );
    assert!(
        admissions
            .iter()
            .all(|item| matches!(item.status(), AdmissionStatus::Accepted))
    );

    for (topic_index, id, receiver) in &mut subscriptions {
        let outcome = receiver.receive(Duration::ZERO).unwrap();
        if *topic_index == TARGET_TOPIC {
            assert!(
                matches!(outcome, ReceiveOutcome::Message(_)),
                "target subscriber {id} missed the message"
            );
        } else {
            assert!(
                matches!(outcome, ReceiveOutcome::TimedOut),
                "unrelated subscriber {id} received a message"
            );
        }
    }
}

#[test]
fn test_topic_type_rebind_after_last_subscription_closes() {
    let spi = create(&LocalEventBusConfig::default());
    let mut first = spi
        .subscribe(request_with_payload_type(101, "typed.topic", TypeId::of::<u32>()))
        .unwrap();
    let conflict = match spi.subscribe(request_with_payload_type(102, "typed.topic", TypeId::of::<String>())) {
        Ok(_) => panic!("the same topic name cannot have conflicting native payload types"),
        Err(error) => error,
    };
    assert!(matches!(
        conflict,
        SpiError::Operation {
            kind: "topic_type_conflict",
            ..
        }
    ));
    first.close().unwrap();

    let mut replacement = spi
        .subscribe(request_with_payload_type(103, "typed.topic", TypeId::of::<String>()))
        .expect("a topic may use a new payload type after its last subscriber closes");
    let message = OutboundMessage::new(
        TopicAddress::new("typed.topic").unwrap(),
        EventId::new("typed-rebound").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(String::from("replacement payload"))),
    );
    let PublishAcknowledgement::DestinationAdmissions(admissions) = spi.publish(message).unwrap() else {
        panic!("local provider returns destination admissions");
    };
    assert_eq!(1, admissions.len());
    assert_eq!(Id::new(103), admissions[0].subscription_id());
    assert!(matches!(admissions[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(received) = replacement.receive(Duration::ZERO).unwrap() else {
        panic!("replacement subscriber must receive the new payload type");
    };
    let TransportPayload::Native(payload) = received.payload() else {
        panic!("replacement payload must remain native");
    };
    assert_eq!("replacement payload", payload.downcast_ref::<String>().unwrap());
}

#[test]
fn test_dropped_subscription_id_can_be_reused_across_topics() {
    let spi = create(&LocalEventBusConfig::default());
    let stale = spi.subscribe(request(176, "stale.before")).unwrap();
    drop(stale);

    let mut replacement = spi
        .subscribe(request(176, "stale.after"))
        .expect("a dropped subscription no longer reserves its provider-wide ID");
    let PublishAcknowledgement::DestinationAdmissions(admissions) = spi.publish(outbound("stale.after", 42)).unwrap()
    else {
        panic!("local provider returns destination admissions");
    };

    assert_eq!(1, admissions.len());
    assert_eq!(Id::new(176), admissions[0].subscription_id());
    assert!(matches!(
        replacement.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Message(_)
    ));
}

#[test]
fn test_topic_type_conflict_publish_is_atomic() {
    let spi = create(&LocalEventBusConfig::default());
    let mut first = spi.subscribe(request(111, "typed.publish")).unwrap();
    let mut second = spi.subscribe(request(112, "typed.publish")).unwrap();
    let message = OutboundMessage::new(
        TopicAddress::new("typed.publish").unwrap(),
        EventId::new("typed-conflict").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(String::from("wrong type"))),
    );

    let error = spi.publish(message).unwrap_err();
    assert_pre_admission_publish_error(&error, "topic_type_conflict");
    assert!(matches!(
        first.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    assert!(matches!(
        second.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::TimedOut
    ));

    let bus = EventBus::local(LocalEventBusConfig::default()).unwrap();
    let topic = Topic::<u32>::new("facade.typed.publish").unwrap();
    let _subscription = bus
        .subscribe(SubscribeRequest::new("facade-typed-subscriber", topic).unwrap(), |_| {})
        .unwrap();
    let event_id = EventId::new("facade-typed-conflict").unwrap();
    let request = PublishRequest::<String>::builder()
        .topic(Topic::new("facade.typed.publish").unwrap())
        .payload(String::from("wrong type"))
        .event_id(event_id.clone())
        .build()
        .unwrap();
    let failure = bus.publish(request).unwrap_err();
    assert_eq!(event_id, *failure.event_id());
    assert_eq!(qubit_event_bus::model::PublishEffect::NotAccepted, failure.effect());
    assert!(matches!(
        failure.cause(),
        qubit_event_bus::error::PublishError::Spi(SpiError::Publish {
            kind: "topic_type_conflict",
            ..
        })
    ));
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();
}

fn assert_pre_admission_publish_error(error: &SpiError, expected_kind: &str) {
    assert_eq!(expected_kind, error.kind());
    assert_eq!(Some(false), error.retryable());
    assert_eq!(
        qubit_event_bus::model::PublishEffect::NotAccepted,
        error.publish_effect()
    );
    assert!(matches!(
        error,
        SpiError::Publish {
            effect: qubit_event_bus::model::PublishEffect::NotAccepted,
            ..
        }
    ));
}

#[test]
fn test_local_pre_admission_failures_report_not_accepted() {
    use std::num::NonZeroUsize;

    use qubit_event_bus::model::ContentType;
    use qubit_event_bus::model::SchemaId;
    use qubit_event_bus::spi::EncodedPayload;

    let unsupported = OutboundMessage::new(
        TopicAddress::new("invalid.payload").unwrap(),
        EventId::new("invalid-payload").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Encoded(EncodedPayload::new(
            Arc::from([1_u8, 2_u8]),
            ContentType::APPLICATION_OCTET_STREAM,
            None::<SchemaId>,
        )),
    );
    assert_pre_admission_publish_error(
        &create(&LocalEventBusConfig::default())
            .publish(unsupported)
            .unwrap_err(),
        "unsupported_payload_mode",
    );

    let overflow = outbound_with_delay("invalid.delay", 1, Some(Duration::MAX));
    assert_pre_admission_publish_error(
        &create(&LocalEventBusConfig::default()).publish(overflow).unwrap_err(),
        "delay_deadline_overflow",
    );

    let closed = create(&LocalEventBusConfig::default());
    assert_eq!(
        ShutdownOutcome::Complete,
        closed.shutdown(ShutdownMode::Immediate).unwrap()
    );
    assert_pre_admission_publish_error(
        &closed.publish(outbound("closed.topic", 1)).unwrap_err(),
        "provider_closed",
    );

    let weighted =
        create(&LocalEventBusConfig::new().max_total_outstanding_weight_bytes(NonZeroUsize::new(16).unwrap()));
    assert_pre_admission_publish_error(
        &weighted.publish(outbound("missing.weight", 1)).unwrap_err(),
        "missing_native_payload_weight",
    );
}

#[test]
fn test_capacity_counts_in_flight() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(1));
    let mut subscription = spi.subscribe(request(121, "capacity.inflight")).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(accepted) =
        spi.publish(outbound("capacity.inflight", 1)).unwrap()
    else {
        panic!("local provider returns destination admissions");
    };
    assert!(matches!(accepted[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("first event should be received");
    };

    let PublishAcknowledgement::DestinationAdmissions(rejected) =
        spi.publish(outbound("capacity.inflight", 2)).unwrap()
    else {
        panic!("local provider returns destination admissions");
    };
    assert!(matches!(rejected[0].status(), AdmissionStatus::Rejected(_)));

    subscription
        .settle(message.take_settlement().as_ref().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(accepted) =
        spi.publish(outbound("capacity.inflight", 3)).unwrap()
    else {
        panic!("local provider returns destination admissions");
    };
    assert!(matches!(accepted[0].status(), AdmissionStatus::Accepted));
}

#[test]
fn test_capacity_retry_preserves_reservation() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(1));
    let mut subscription = spi.subscribe(request(122, "capacity.retry")).unwrap();
    let _ = spi.publish(outbound("capacity.retry", 1)).unwrap();
    let ReceiveOutcome::Message(mut message) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("event should be received");
    };
    let PublishAcknowledgement::DestinationAdmissions(rejected) = spi.publish(outbound("capacity.retry", 2)).unwrap()
    else {
        panic!("local provider returns destination admissions");
    };
    assert!(matches!(rejected[0].status(), AdmissionStatus::Rejected(_)));
    subscription
        .settle(message.take_settlement().as_ref().unwrap(), DeliveryDisposition::Retry)
        .unwrap();
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Message(_)
    ));
}

#[test]
fn test_idle_wait_includes_delayed_queued_message() {
    let bus = EventBus::local(LocalEventBusConfig::new().queue_capacity(2)).unwrap();
    let topic = Topic::<u32>::new("idle.delayed").unwrap();
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("idle-delayed", topic.clone()).expect("valid subscriber ID"),
            |_| {},
        )
        .unwrap();
    let request = PublishRequest::builder()
        .topic(topic.clone())
        .payload(1)
        .delay(Duration::from_secs(30))
        .build()
        .unwrap();
    let _ = bus.publish(request).unwrap();

    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::ZERO)).unwrap(),
        WaitOutcome::TimedOut
    );
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();
}

#[test]
fn test_idle_wait_includes_in_flight_message() {
    let spi = create(&LocalEventBusConfig::default());
    let mut receiver = spi.subscribe(request(131, "idle.inflight")).unwrap();
    let bus = EventBus::from_spi(ProviderId::new("local").unwrap(), spi.clone()).expect("valid provider capabilities");
    let topic = Topic::<u32>::new("idle.inflight").unwrap();
    let _ = bus.publish(PublishRequest::new(topic.clone(), 7).unwrap()).unwrap();
    let ReceiveOutcome::Message(mut message) = receiver.receive(Duration::ZERO).unwrap() else {
        panic!("published message is available");
    };

    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::ZERO)).unwrap(),
        WaitOutcome::TimedOut
    );
    receiver
        .settle(message.take_settlement().as_ref().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::from_secs(1))).unwrap(),
        WaitOutcome::Idle
    );
}

#[test]
fn test_idle_wait_wakes_when_subscription_closes() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(2));
    let mut receiver = spi.subscribe(request(132, "idle.close")).unwrap();
    let bus = EventBus::from_spi(ProviderId::new("local").unwrap(), spi.clone()).expect("valid provider capabilities");
    let topic = Topic::<u32>::new("idle.close").unwrap();
    let _ = bus.publish(PublishRequest::new(topic.clone(), 8).unwrap()).unwrap();
    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::ZERO)).unwrap(),
        WaitOutcome::TimedOut
    );
    let (started_tx, started_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();
    let waiter_bus = bus.clone();
    let waiter_topic = topic.clone();
    let waiter = spawn(move || {
        started_tx.send(()).unwrap();
        result_tx.send(waiter_bus.wait_for_idle(&waiter_topic, None)).unwrap();
    });
    started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    receiver.close().unwrap();
    assert_eq!(
        result_rx.recv_timeout(Duration::from_secs(1)).unwrap().unwrap(),
        WaitOutcome::Idle
    );
    waiter.join().unwrap();
}

#[test]
fn test_idle_wait_is_unsupported_for_generic_provider() {
    let spi = Arc::new(support::fake_spi::FakeEventBusSpi::new());
    let bus = EventBus::from_spi(ProviderId::new("fake").unwrap(), spi).expect("valid provider capabilities");
    let topic = Topic::<u32>::new("idle.unsupported").unwrap();

    assert!(matches!(
        bus.wait_for_idle(&topic, Some(Duration::ZERO)),
        Err(LifecycleError::IdleWaitUnsupported)
    ));
}

/// Verifies that the local facade serializes deliveries with a shared key in
/// enqueue order.
#[test]
fn test_local_facade_serializes_same_ordering_key_and_preserves_enqueue_order() {
    let bus = EventBus::local(LocalEventBusConfig::new().queue_capacity(8)).unwrap();
    let topic = Topic::<u32>::new("local.ordered").unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let (first_started_tx, first_started_rx) = mpsc::channel();
    let (release_first_tx, release_first_rx) = mpsc::channel();
    let (handler_done_tx, handler_done_rx) = mpsc::channel();
    let release_first_rx = Mutex::new(release_first_rx);
    let observed_by_handler = observed.clone();
    let active_by_handler = active.clone();
    let maximum_by_handler = max_active.clone();
    let done_by_handler = handler_done_tx.clone();
    let options = SubscribeOptions::builder()
        .ordering_policy(OrderingPolicy::PerKey)
        .build();
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("ordered-local", topic.clone())
                .expect("valid subscriber ID")
                .with_options(options),
            move |delivery: Delivery<u32>| {
                let current = active_by_handler.fetch_add(1) + 1;
                maximum_by_handler.fetch_max(current);
                observed_by_handler.lock().unwrap().push(*delivery.payload());
                if *delivery.payload() == 1 {
                    first_started_tx.send(()).unwrap();
                    release_first_rx.lock().unwrap().recv().unwrap();
                }
                done_by_handler.send(*delivery.payload()).unwrap();
                active_by_handler.fetch_sub(1);
            },
        )
        .unwrap();

    for value in [1, 2] {
        let request = PublishRequest::builder()
            .topic(topic.clone())
            .payload(value)
            .ordering_key("customer-1")
            .build()
            .unwrap();
        let _ = bus.publish(request).unwrap();
        if value == 1 {
            first_started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        }
    }
    release_first_tx.send(()).unwrap();
    assert_eq!(handler_done_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
    assert_eq!(handler_done_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::from_secs(2))).unwrap(),
        WaitOutcome::Idle
    );

    assert_eq!(*observed.lock().unwrap(), [1, 2]);
    assert_eq!(max_active.load(), 1);
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();
}

#[test]
fn test_local_facade_allows_a_different_ordering_key_to_progress_while_one_handler_is_blocked() {
    let bus = EventBus::local(LocalEventBusConfig::new().queue_capacity(4)).unwrap();
    let topic = Topic::<u32>::new("local.cross-key").unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let (done_tx, done_rx) = mpsc::channel();
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("cross-key", topic.clone())
                .expect("valid subscriber ID")
                .with_options(
                    SubscribeOptions::builder()
                        .ordering_policy(OrderingPolicy::PerKey)
                        .build(),
                ),
            move |delivery: Delivery<u32>| {
                if *delivery.payload() == 1 {
                    started_tx.send(()).unwrap();
                    release_rx.lock().unwrap().recv().unwrap();
                }
                done_tx.send(*delivery.payload()).unwrap();
            },
        )
        .unwrap();
    let publish = |value, key| {
        PublishRequest::builder()
            .topic(topic.clone())
            .payload(value)
            .ordering_key(key)
            .build()
            .unwrap()
    };
    let _ = bus.publish(publish(1, "key-a")).unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let _ = bus.publish(publish(2, "key-a")).unwrap();
    let _ = bus.publish(publish(3, "key-b")).unwrap();

    let progressed = done_rx.recv_timeout(Duration::from_millis(150)).ok();
    let _ = release_tx.send(());
    let mut completed = vec![done_rx.recv_timeout(Duration::from_secs(2)).unwrap()];
    completed.push(done_rx.recv_timeout(Duration::from_secs(2)).unwrap());
    assert_eq!(
        bus.wait_for_idle(&topic, Some(Duration::from_secs(2))).unwrap(),
        WaitOutcome::Idle
    );
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();

    assert_eq!(progressed, Some(3), "key-b delivery must not wait behind key-a handler");
    assert!(completed.contains(&1));
    assert!(completed.contains(&2));
}

#[test]
fn test_local_facade_delayed_message_does_not_block_immediate_message_on_another_key() {
    let bus = EventBus::local(LocalEventBusConfig::new().queue_capacity(2)).unwrap();
    let topic = Topic::<u32>::new("local.delay-cross-key").unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let subscription = bus
        .subscribe(
            SubscribeRequest::new("delay-cross-key", topic.clone())
                .expect("valid subscriber ID")
                .with_options(
                    SubscribeOptions::builder()
                        .ordering_policy(OrderingPolicy::PerKey)
                        .build(),
                ),
            move |delivery: Delivery<u32>| {
                done_tx.send(*delivery.payload()).unwrap();
            },
        )
        .unwrap();
    let delayed = PublishRequest::builder()
        .topic(topic.clone())
        .payload(1)
        .ordering_key("key-a")
        .delay(Duration::from_secs(30))
        .build()
        .unwrap();
    let immediate = PublishRequest::builder()
        .topic(topic.clone())
        .payload(2)
        .ordering_key("key-b")
        .build()
        .unwrap();
    let _ = bus.publish(delayed).unwrap();
    let immediate_receipt = bus.publish(immediate).unwrap();
    let progressed = done_rx.recv_timeout(Duration::from_secs(2)).ok();
    subscription.cancel().unwrap();
    let _ = bus.shutdown(ShutdownMode::Immediate).unwrap();

    assert_eq!(progressed, Some(2), "a not-yet-due key-a message must not block key-b");
    assert!(
        matches!(immediate_receipt.acknowledgement(), PublishAcknowledgement::DestinationAdmissions(items)
        if matches!(items.as_slice(), [item] if matches!(item.status(), AdmissionStatus::Accepted)))
    );
}

#[test]
fn test_local_subscription_redelivers_retry_and_settlement_is_idempotent() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(11, "events")).unwrap();
    let _ = spi.publish(outbound("events", 7)).unwrap();

    let ReceiveOutcome::Message(mut message) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("published message is available");
    };
    let token = message.take_settlement().unwrap();
    subscription.settle(&token, DeliveryDisposition::Retry).unwrap();
    subscription.settle(&token, DeliveryDisposition::Retry).unwrap();
    let conflict = subscription.settle(&token, DeliveryDisposition::Accept).unwrap_err();
    assert_eq!("invalid_settlement_token", conflict.kind());

    let ReceiveOutcome::Message(mut redelivery) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("retry disposition requeues the same event");
    };
    assert_eq!("event-7", redelivery.id().as_str());
    let redelivery_token = redelivery.take_settlement().unwrap();
    subscription
        .settle(&redelivery_token, DeliveryDisposition::Accept)
        .unwrap();
    subscription
        .settle(&redelivery_token, DeliveryDisposition::Accept)
        .unwrap();
    assert_eq!(
        "invalid_settlement_token",
        subscription
            .settle(&redelivery_token, DeliveryDisposition::Retry)
            .unwrap_err()
            .kind()
    );
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::TimedOut
    ));
}

#[test]
fn test_local_provider_attempt_counts_successful_receive_and_resets_on_republish() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(910, "provider.attempt")).unwrap();
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    let _ = spi.publish(outbound("provider.attempt", 91)).unwrap();

    let ReceiveOutcome::Message(mut first) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("published event is available");
    };
    assert_eq!(Some(1), first.provider_attempt().map(NonZeroU32::get));
    let first_token = first.take_settlement().unwrap();
    subscription.settle(&first_token, DeliveryDisposition::Retry).unwrap();
    subscription.settle(&first_token, DeliveryDisposition::Retry).unwrap();

    let ReceiveOutcome::Message(mut second) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("retried event is available");
    };
    assert_eq!(Some(2), second.provider_attempt().map(NonZeroU32::get));
    let second_token = second.take_settlement().unwrap();
    subscription.settle(&second_token, DeliveryDisposition::Retry).unwrap();

    let ReceiveOutcome::Message(mut third) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("second retry is available");
    };
    assert_eq!(Some(3), third.provider_attempt().map(NonZeroU32::get));
    subscription
        .settle(&third.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();

    let _ = spi.publish(outbound("provider.attempt", 91)).unwrap();
    let ReceiveOutcome::Message(republished) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("republished event is available");
    };
    assert_eq!(Some(1), republished.provider_attempt().map(NonZeroU32::get));
}

#[test]
fn test_local_provider_attempt_is_independent_for_fanout_copies() {
    let spi = create(&LocalEventBusConfig::default());
    let mut first = spi.subscribe(request(911, "provider.fanout")).unwrap();
    let mut second = spi.subscribe(request(912, "provider.fanout")).unwrap();
    let _ = spi.publish(outbound("provider.fanout", 92)).unwrap();

    let ReceiveOutcome::Message(mut first_message) = first.receive(Duration::ZERO).unwrap() else {
        panic!("first fanout copy is available");
    };
    assert_eq!(Some(1), first_message.provider_attempt().map(NonZeroU32::get));
    first
        .settle(&first_message.take_settlement().unwrap(), DeliveryDisposition::Retry)
        .unwrap();

    let ReceiveOutcome::Message(second_message) = second.receive(Duration::ZERO).unwrap() else {
        panic!("second fanout copy is available");
    };
    assert_eq!(Some(1), second_message.provider_attempt().map(NonZeroU32::get));
    let ReceiveOutcome::Message(first_retry) = first.receive(Duration::ZERO).unwrap() else {
        panic!("first fanout copy is retried independently");
    };
    assert_eq!(Some(2), first_retry.provider_attempt().map(NonZeroU32::get));
}

#[test]
fn test_local_subscription_retry_preserves_same_key_order_at_capacity() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(2));
    let mut subscription = spi.subscribe(request(41, "events")).unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 1, "orders", None))
        .unwrap();

    let ReceiveOutcome::Message(mut first) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("first event is available");
    };
    let first_token = first.take_settlement().expect("first event requires settlement");
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 2, "orders", None))
        .unwrap();
    subscription
        .settle(&first_token, DeliveryDisposition::Retry)
        .expect("retry reuses the reservation held by its in-flight delivery");

    let ReceiveOutcome::Message(mut redelivery) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("retried event is immediately available");
    };
    assert_eq!("event-1", redelivery.id().as_str());
    subscription
        .settle(&redelivery.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    let ReceiveOutcome::Message(second) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("same-key successor follows its retried predecessor");
    };
    assert_eq!("event-2", second.id().as_str());
}

#[test]
fn test_local_subscription_retry_preserves_key_fifo_while_other_key_progresses() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(3));
    let mut subscription = spi.subscribe(request(142, "events")).unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay(
            "events",
            1,
            "orders",
            Some(Duration::from_millis(20)),
        ))
        .unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 2, "orders", None))
        .unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 3, "customers", None))
        .unwrap();

    let ReceiveOutcome::Message(mut other_key) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("an immediate ordering key can pass the delayed key head");
    };
    assert_eq!("event-3", other_key.id().as_str());
    let other_token = other_key.take_settlement().expect("delivery requires settlement");
    subscription
        .settle(&other_token, DeliveryDisposition::Accept)
        .expect("other key completes independently");

    let ReceiveOutcome::Message(mut first) = subscription.receive(Duration::from_secs(1)).unwrap() else {
        panic!("the delayed order becomes ready");
    };
    assert_eq!("event-1", first.id().as_str());
    let first_token = first.take_settlement().expect("delivery requires settlement");
    subscription
        .settle(&first_token, DeliveryDisposition::Retry)
        .expect("retry restores the first event to its key lane");

    let ReceiveOutcome::Message(mut redelivery) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("the retried event is available");
    };
    assert_eq!("event-1", redelivery.id().as_str());
    subscription
        .settle(
            &redelivery.take_settlement().expect("redelivery requires settlement"),
            DeliveryDisposition::Accept,
        )
        .unwrap();
    let ReceiveOutcome::Message(successor) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("the same-key successor follows the accepted redelivery");
    };
    assert_eq!("event-2", successor.id().as_str());
}

#[test]
fn test_local_native_delay_hides_the_message_until_its_deadline() {
    let spi = create(&LocalEventBusConfig::default());
    assert_eq!(DelayedDeliveryCapability::Native, spi.capabilities().delayed_delivery());
    let mut subscription = spi.subscribe(request(16, "events")).unwrap();
    let _ = spi
        .publish(outbound_with_delay("events", 9, Some(Duration::from_millis(25))))
        .unwrap();
    let _ = spi.publish(outbound("events", 10)).unwrap();

    for expected in [9, 10] {
        let ReceiveOutcome::Message(message) = subscription.receive(Duration::from_secs(2)).unwrap() else {
            panic!("local queue delivers each event after the preceding delayed event");
        };
        assert_eq!(format!("event-{expected}"), message.id().as_str());
    }
}

#[test]
fn test_local_spi_delayed_key_does_not_block_ready_other_key_but_keeps_its_own_order() {
    let spi = create(&LocalEventBusConfig::default());
    assert_eq!(OrderingCapability::PerKey, spi.capabilities().ordering());
    let mut subscription = spi.subscribe(request(17, "events")).unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay(
            "events",
            20,
            "key-a",
            Some(Duration::from_millis(120)),
        ))
        .unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 30, "key-b", None))
        .unwrap();
    let _ = spi
        .publish(outbound_with_key_and_delay("events", 21, "key-a", None))
        .unwrap();

    let ReceiveOutcome::Message(other_key) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("ready key-b message can pass a delayed key-a message");
    };
    assert_eq!("event-30", other_key.id().as_str());
    for expected in [20, 21] {
        let ReceiveOutcome::Message(message) = subscription.receive(Duration::from_secs(1)).unwrap() else {
            panic!("key-a successor waits for its delayed predecessor");
        };
        assert_eq!(format!("event-{expected}"), message.id().as_str());
    }
}

#[test]
fn test_local_subscription_timeout_close_and_bus_shutdown_are_stable() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(21, "events")).unwrap();
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    assert!(matches!(
        subscription.receive(Duration::from_millis(10)).unwrap(),
        ReceiveOutcome::TimedOut
    ));

    subscription.close().unwrap();
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Closed
    ));
    let mode = ShutdownMode::Graceful {
        timeout: Duration::ZERO,
    };
    assert_eq!(ShutdownOutcome::Complete, spi.shutdown(mode).unwrap());
    assert_eq!(ShutdownOutcome::Complete, spi.shutdown(mode).unwrap());
    assert_eq!(
        "provider_closed",
        spi.publish(outbound("events", 1)).unwrap_err().kind()
    );
}

#[test]
fn test_local_receiver_close_discards_provider_queued_messages() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(23, "events")).unwrap();
    let _ = spi.publish(outbound("events", 3)).unwrap();

    subscription.close().unwrap();
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Closed
    ));
}

#[test]
fn test_immediate_shutdown_discards_pending_messages_and_closes_receivers() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(24, "events")).unwrap();
    let _ = spi.publish(outbound("events", 4)).unwrap();

    assert_eq!(
        ShutdownOutcome::Complete,
        spi.shutdown(ShutdownMode::Immediate).unwrap()
    );
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Closed
    ));
    assert_eq!(
        ShutdownOutcome::Complete,
        spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(1)
        })
        .unwrap()
    );
}

#[test]
fn test_graceful_shutdown_reports_when_queued_delivery_cannot_be_drained() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(26, "events")).unwrap();
    let _ = spi.publish(outbound("events", 2)).unwrap();

    let result = spi
        .shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_millis(1),
        })
        .unwrap();
    assert_eq!(ShutdownOutcome::TimedOut, result);
    assert!(matches!(
        subscription.receive(Duration::ZERO).unwrap(),
        ReceiveOutcome::Closed
    ));
    assert_eq!(result, spi.shutdown(ShutdownMode::Immediate).unwrap());
}

#[test]
fn test_graceful_shutdown_waits_for_in_flight_settlement() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(27, "events")).unwrap();
    let _ = spi.publish(outbound("events", 3)).unwrap();
    let shutdown_spi = spi.clone();
    let shutdown = spawn(move || {
        shutdown_spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(1),
        })
    });

    let ReceiveOutcome::Message(mut message) = subscription.receive(Duration::from_secs(1)).unwrap() else {
        panic!("graceful shutdown keeps an in-flight delivery available for settlement");
    };
    subscription
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    assert_eq!(ShutdownOutcome::Complete, shutdown.join().unwrap().unwrap());
}

#[test]
fn test_local_config_rejects_zero_capacity_and_provider_options() {
    assert!(LocalEventBusConfig::new().queue_capacity(0).validate().is_err());

    let invalid =
        EventBusConfig::default().with_provider_options([("local.queue_capacity".to_owned(), "0".to_owned())].into());
    assert!(provider().create_configured(&invalid).is_err());
}

#[test]
fn test_local_config_total_outstanding_round_trips_and_rejects_invalid_values() {
    let default_config = LocalEventBusConfig::default();
    assert_eq!(65_536, default_config.get_max_total_outstanding());

    let configured = LocalEventBusConfig::new().max_total_outstanding(2);
    assert_eq!(2, configured.get_max_total_outstanding());
    assert_eq!(
        Some("2"),
        configured
            .provider_options()
            .get("local.max_total_outstanding")
            .map(String::as_str)
    );
    let valid = EventBusConfig::default().with_provider_options(configured.provider_options());
    assert!(provider().create_configured(&valid).is_ok());

    assert!(LocalEventBusConfig::new().max_total_outstanding(0).validate().is_err());
    for value in ["0", "not-a-number"] {
        let invalid = EventBusConfig::default()
            .with_provider_options([("local.max_total_outstanding".to_owned(), value.to_owned())].into());
        assert!(
            provider().create_configured(&invalid).is_err(),
            "accepted invalid total capacity {value}"
        );
    }
}

#[test]
fn test_provider_total_capacity_counts_in_flight_until_terminal_settlement() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(2).max_total_outstanding(1));
    let mut first = spi.subscribe(request(701, "capacity.first")).unwrap();
    let mut second = spi.subscribe(request(702, "capacity.second")).unwrap();

    let PublishAcknowledgement::DestinationAdmissions(first_admission) =
        spi.publish(outbound("capacity.first", 1)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(first_admission[0].status(), AdmissionStatus::Accepted));

    let PublishAcknowledgement::DestinationAdmissions(rejected) = spi.publish(outbound("capacity.second", 2)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(
        rejected[0].status(),
        AdmissionStatus::Rejected(reason) if reason.as_ref() == "provider outstanding capacity is full"
    ));

    let ReceiveOutcome::Message(mut message) = first.receive(Duration::ZERO).unwrap() else {
        panic!("accepted message is available for settlement");
    };
    let token = message.take_settlement().unwrap();
    first.settle(&token, DeliveryDisposition::Retry).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(rejected) = spi.publish(outbound("capacity.second", 3)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(rejected[0].status(), AdmissionStatus::Rejected(_)));

    let ReceiveOutcome::Message(mut retried) = first.receive(Duration::ZERO).unwrap() else {
        panic!("retried message remains available");
    };
    first
        .settle(&retried.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(accepted) = spi.publish(outbound("capacity.second", 4)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(accepted[0].status(), AdmissionStatus::Accepted));

    let ReceiveOutcome::Message(mut second_message) = second.receive(Duration::ZERO).unwrap() else {
        panic!("accepted message is available for rejection");
    };
    second
        .settle(&second_message.take_settlement().unwrap(), DeliveryDisposition::Reject)
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(accepted) = spi.publish(outbound("capacity.first", 5)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(accepted[0].status(), AdmissionStatus::Accepted));
    first.close().unwrap();
    let PublishAcknowledgement::DestinationAdmissions(accepted) = spi.publish(outbound("capacity.second", 6)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert!(matches!(accepted[0].status(), AdmissionStatus::Accepted));
}

#[test]
fn test_provider_total_capacity_preserves_partial_destination_admissions() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(2).max_total_outstanding(1));
    let _first = spi.subscribe(request(711, "capacity.partial")).unwrap();
    let _second = spi.subscribe(request(712, "capacity.partial")).unwrap();

    let PublishAcknowledgement::DestinationAdmissions(admissions) =
        spi.publish(outbound("capacity.partial", 7)).unwrap()
    else {
        panic!("local provider reports per destination admission");
    };
    assert_eq!(2, admissions.len());
    assert_eq!(
        1,
        admissions
            .iter()
            .filter(|admission| matches!(admission.status(), AdmissionStatus::Accepted))
            .count()
    );
    assert_eq!(
        1,
        admissions
            .iter()
            .filter(|admission| matches!(
                admission.status(),
                AdmissionStatus::Rejected(reason) if reason.as_ref() == "provider outstanding capacity is full"
            ))
            .count()
    );
}

#[test]
fn test_local_admission_rotates_after_settlement() {
    let spi = create(&LocalEventBusConfig::new().max_total_outstanding(1));
    let mut later = spi.subscribe(request(22, "capacity.rotate")).unwrap();
    let mut earlier = spi.subscribe(request(11, "capacity.rotate")).unwrap();
    let expected_accepted_ids = [11_u64, 22, 11, 22, 11, 22];

    for (round, expected_id) in expected_accepted_ids.into_iter().enumerate() {
        let PublishAcknowledgement::DestinationAdmissions(admissions) =
            spi.publish(outbound("capacity.rotate", round as u32)).unwrap()
        else {
            panic!("local provider reports per-destination admissions");
        };
        assert_eq!(
            [11, 22],
            admissions
                .iter()
                .map(|a| a.subscription_id().value())
                .collect::<Vec<_>>()
                .as_slice()
        );
        let accepted = admissions
            .iter()
            .filter(|a| matches!(a.status(), AdmissionStatus::Accepted))
            .collect::<Vec<_>>();
        assert_eq!(1, accepted.len());
        assert_eq!(expected_id, accepted[0].subscription_id().value());
        let (receiver, other) = if expected_id == 11 {
            (&mut earlier, &mut later)
        } else {
            (&mut later, &mut earlier)
        };
        let ReceiveOutcome::Message(mut message) = receiver.receive(Duration::ZERO).unwrap() else {
            panic!("accepted target must receive its event");
        };
        assert!(matches!(
            other.receive(Duration::ZERO).unwrap(),
            ReceiveOutcome::TimedOut
        ));
        receiver
            .settle(
                &message
                    .take_settlement()
                    .expect("accepted delivery has a settlement token"),
                DeliveryDisposition::Accept,
            )
            .unwrap();
    }
    earlier.close().unwrap();
    later.close().unwrap();
}

#[test]
fn test_local_admission_rotates_three_targets() {
    let spi = create(&LocalEventBusConfig::new().max_total_outstanding(1));
    let mut first = spi.subscribe(request(11, "capacity.rotate-three")).unwrap();
    let mut second = spi.subscribe(request(22, "capacity.rotate-three")).unwrap();
    let mut third = spi.subscribe(request(33, "capacity.rotate-three")).unwrap();

    for (round, expected_id) in [11_u64, 22, 33, 11, 22, 33].into_iter().enumerate() {
        let PublishAcknowledgement::DestinationAdmissions(admissions) =
            spi.publish(outbound("capacity.rotate-three", round as u32)).unwrap()
        else {
            panic!("local provider reports per-destination admissions");
        };
        assert_eq!(
            [11, 22, 33],
            admissions
                .iter()
                .map(|a| a.subscription_id().value())
                .collect::<Vec<_>>()
                .as_slice()
        );
        let accepted = admissions
            .iter()
            .filter(|a| matches!(a.status(), AdmissionStatus::Accepted))
            .collect::<Vec<_>>();
        assert_eq!(1, accepted.len());
        assert_eq!(expected_id, accepted[0].subscription_id().value());
        let receiver: &mut dyn EventSubscriptionSpi = match expected_id {
            11 => first.as_mut(),
            22 => second.as_mut(),
            33 => third.as_mut(),
            _ => unreachable!(),
        };
        let ReceiveOutcome::Message(mut message) = receiver.receive(Duration::ZERO).unwrap() else {
            panic!("accepted target must receive its event");
        };
        receiver
            .settle(
                &message
                    .take_settlement()
                    .expect("accepted delivery has a settlement token"),
                DeliveryDisposition::Accept,
            )
            .unwrap();
        for (id, rejected) in [(11, &mut first), (22, &mut second), (33, &mut third)] {
            if id != expected_id {
                assert!(matches!(
                    rejected.receive(Duration::ZERO).unwrap(),
                    ReceiveOutcome::TimedOut
                ));
            }
        }
    }
    first.close().unwrap();
    second.close().unwrap();
    third.close().unwrap();
}

#[test]
fn test_local_admission_rotation_survives_full_capacity_and_membership_changes() {
    let config = LocalEventBusConfig::new()
        .max_total_outstanding(8)
        .max_total_outstanding_weight_bytes(NonZeroUsize::new(1).unwrap());
    let spi = create(&config);
    let mut first = spi.subscribe(request(11, "capacity.rotate-changes")).unwrap();
    let mut second = spi.subscribe(request(22, "capacity.rotate-changes")).unwrap();
    let weighted_publish =
        |id| outbound("capacity.rotate-changes", id).with_native_payload_weight_bytes(NonZeroUsize::new(1).unwrap());

    let PublishAcknowledgement::DestinationAdmissions(first_admissions) = spi.publish(weighted_publish(1)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert!(matches!(first_admissions[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = first.receive(Duration::ZERO).unwrap() else {
        panic!("initial target receives its event");
    };
    first
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();

    assert_eq!(
        Some(true),
        spi.wait_for_topic_idle(
            &TopicAddress::new("capacity.rotate-changes").unwrap(),
            Some(Duration::ZERO)
        )
        .unwrap()
    );
    let PublishAcknowledgement::DestinationAdmissions(second_admissions) = spi.publish(weighted_publish(2)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert!(matches!(second_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = second.receive(Duration::ZERO).unwrap() else {
        panic!("successor target receives its event");
    };

    let PublishAcknowledgement::DestinationAdmissions(full_admissions) = spi.publish(weighted_publish(3)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert!(
        full_admissions
            .iter()
            .all(|admission| matches!(admission.status(), AdmissionStatus::Rejected(_)))
    );
    second
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    let PublishAcknowledgement::DestinationAdmissions(after_full_admissions) =
        spi.publish(weighted_publish(4)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert!(matches!(after_full_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = second.receive(Duration::ZERO).unwrap() else {
        panic!("rotated target receives after a rejected round");
    };
    second
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();

    second.close().unwrap();
    let mut inserted = spi.subscribe(request(33, "capacity.rotate-changes")).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(inserted_admissions) = spi.publish(weighted_publish(5)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert!(matches!(inserted_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = inserted.receive(Duration::ZERO).unwrap() else {
        panic!("new successor target receives its event");
    };
    inserted
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();

    first.close().unwrap();
    inserted.close().unwrap();
    let mut recreated_first = spi.subscribe(request(7, "capacity.rotate-changes")).unwrap();
    let mut recreated_second = spi.subscribe(request(9, "capacity.rotate-changes")).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(recreated_admissions) = spi.publish(weighted_publish(6)).unwrap()
    else {
        panic!("local provider reports per-destination admissions");
    };
    assert_eq!(7, recreated_admissions[0].subscription_id().value());
    assert!(matches!(recreated_admissions[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = recreated_first.receive(Duration::ZERO).unwrap() else {
        panic!("rebuilt topic starts from its minimum ID");
    };
    recreated_first
        .settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)
        .unwrap();
    recreated_first.close().unwrap();
    recreated_second.close().unwrap();
}

#[test]
fn test_settlement_rejects_token_from_another_subscription() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(31, "events")).unwrap();
    let foreign = SettlementToken::new(Id::new(32), "event-x".to_owned());
    let error: SpiError = subscription.settle(&foreign, DeliveryDisposition::Accept).unwrap_err();
    assert_eq!("invalid_settlement_token", error.kind());
}

#[test]
fn test_settlement_rejects_forged_provider_state_without_losing_real_token() {
    let spi = create(&LocalEventBusConfig::default());
    let mut subscription = spi.subscribe(request(42, "events")).unwrap();
    let _ = spi.publish(outbound("events", 9)).unwrap();
    let ReceiveOutcome::Message(mut message) = subscription.receive(Duration::ZERO).unwrap() else {
        panic!("published message is available");
    };
    let token = message.take_settlement().expect("message requires settlement");
    let forged = SettlementToken::new(Id::new(42), "forged state".to_owned());

    let error = subscription
        .settle(&forged, DeliveryDisposition::Accept)
        .expect_err("a matching subscription ID does not validate forged provider state");
    assert_eq!("invalid_settlement_token", error.kind());
    subscription.settle(&token, DeliveryDisposition::Accept).unwrap();
}

#[test]
fn test_local_settlement_rejects_token_from_distinct_receiver_with_same_id() {
    let first_spi = create(&LocalEventBusConfig::new().queue_capacity(1));
    let second_spi = create(&LocalEventBusConfig::new().queue_capacity(1));
    let mut first = first_spi.subscribe(request(81, "identity")).unwrap();
    let mut second = second_spi.subscribe(request(81, "identity")).unwrap();
    let _ = first_spi.publish(outbound("identity", 1)).unwrap();
    let _ = second_spi.publish(outbound("identity", 2)).unwrap();
    let ReceiveOutcome::Message(mut first_message) = first.receive(Duration::ZERO).unwrap() else {
        panic!("first event")
    };
    let ReceiveOutcome::Message(mut second_message) = second.receive(Duration::ZERO).unwrap() else {
        panic!("second event")
    };
    let old_token = first_message.take_settlement().unwrap();
    let own_token = second_message.take_settlement().unwrap();
    first.settle(&old_token, DeliveryDisposition::Accept).unwrap();
    first.settle(&old_token, DeliveryDisposition::Accept).unwrap();
    assert_eq!(
        "invalid_settlement_token",
        second
            .settle(&old_token, DeliveryDisposition::Accept)
            .unwrap_err()
            .kind()
    );
    assert_eq!(
        "invalid_settlement_token",
        second
            .settle(&old_token, DeliveryDisposition::Reject)
            .unwrap_err()
            .kind()
    );
    let PublishAcknowledgement::DestinationAdmissions(admissions) =
        second_spi.publish(outbound("identity", 3)).unwrap()
    else {
        panic!("local provider reports admission")
    };
    assert!(
        matches!(admissions[0].status(), AdmissionStatus::Rejected(_)),
        "foreign settlement must not release capacity"
    );
    second.settle(&own_token, DeliveryDisposition::Accept).unwrap();
    second.settle(&own_token, DeliveryDisposition::Accept).unwrap();
    assert_eq!(
        "invalid_settlement_token",
        second
            .settle(&own_token, DeliveryDisposition::Reject)
            .unwrap_err()
            .kind()
    );
}

#[test]
fn test_local_settlement_rejects_token_after_same_id_receiver_recreated() {
    let spi = create(&LocalEventBusConfig::new().queue_capacity(1));
    let mut old = spi.subscribe(request(82, "recreated-identity")).unwrap();
    let _ = spi.publish(outbound("recreated-identity", 1)).unwrap();
    let ReceiveOutcome::Message(mut message) = old.receive(Duration::ZERO).unwrap() else {
        panic!("event")
    };
    let old_token = message.take_settlement().unwrap();
    old.settle(&old_token, DeliveryDisposition::Accept).unwrap();
    old.settle(&old_token, DeliveryDisposition::Accept).unwrap();
    old.close().unwrap();
    let mut new = spi.subscribe(request(82, "recreated-identity")).unwrap();
    let _ = spi.publish(outbound("recreated-identity", 2)).unwrap();
    let ReceiveOutcome::Message(mut message) = new.receive(Duration::ZERO).unwrap() else {
        panic!("new event")
    };
    let own_token = message.take_settlement().unwrap();
    assert_eq!(
        "invalid_settlement_token",
        new.settle(&old_token, DeliveryDisposition::Accept).unwrap_err().kind()
    );
    assert_eq!(
        "invalid_settlement_token",
        new.settle(&old_token, DeliveryDisposition::Reject).unwrap_err().kind()
    );
    let PublishAcknowledgement::DestinationAdmissions(admissions) =
        spi.publish(outbound("recreated-identity", 3)).unwrap()
    else {
        panic!("local provider reports admission")
    };
    assert!(matches!(admissions[0].status(), AdmissionStatus::Rejected(_)));
    new.settle(&own_token, DeliveryDisposition::Accept).unwrap();
    new.settle(&own_token, DeliveryDisposition::Accept).unwrap();
    assert_eq!(
        "invalid_settlement_token",
        new.settle(&own_token, DeliveryDisposition::Reject).unwrap_err().kind()
    );
    new.close().unwrap();
}
