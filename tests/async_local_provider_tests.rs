// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Contract checks for the runtime-neutral async local provider.

mod support;

use std::any::TypeId;
#[cfg(target_os = "linux")]
use std::env;
#[cfg(target_os = "linux")]
use std::fs;
use std::future::Future;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize as StdAtomicUsize;
use std::sync::atomic::Ordering as StdOrdering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread;
use std::time::Duration;
use std::time::SystemTime;

use qubit_atomic::atomic::primitive::AtomicUsize;
use qubit_clock::ManualMonotonicClock;
use qubit_clock::ManualTimer;
use qubit_clock::MonotonicClock;
use qubit_clock::MonotonicInstant;
use qubit_clock::StdTimer;
use qubit_clock::TimeError;
use qubit_clock::Timer;
use qubit_clock::TimerFuture;
use qubit_event_bus::AsyncEventBus;
use qubit_event_bus::AsyncEventBusRegistry;
use qubit_event_bus::EventBusConfig;
use qubit_event_bus::error::ConfigurationError;
use qubit_event_bus::local::AsyncLocalEventBusSpi;
use qubit_event_bus::local::LocalEventBusConfig;
use qubit_event_bus::model::AdmissionOutcome;
use qubit_event_bus::model::AdmissionStatus;
use qubit_event_bus::model::ContentType;
use qubit_event_bus::model::EventId;
use qubit_event_bus::model::Headers;
use qubit_event_bus::model::ProviderId;
use qubit_event_bus::model::ProviderOptions;
use qubit_event_bus::model::PublishAcknowledgement;
use qubit_event_bus::model::PublishEffect;
use qubit_event_bus::model::PublishRequest;
use qubit_event_bus::model::SchemaId;
use qubit_event_bus::model::StartPosition;
use qubit_event_bus::model::SubscribeRequest;
use qubit_event_bus::model::SubscriberId;
use qubit_event_bus::model::SubscriptionDurability;
use qubit_event_bus::model::Topic;
use qubit_event_bus::spi::AsyncEventBusSpi;
use qubit_event_bus::spi::AsyncEventSubscriptionSpi;
use qubit_event_bus::spi::DeliveryDisposition;
use qubit_event_bus::spi::EncodedPayload;
use qubit_event_bus::spi::OutboundMessage;
use qubit_event_bus::spi::ReceiveOutcome;
use qubit_event_bus::spi::ShutdownMode;
use qubit_event_bus::spi::ShutdownOutcome;
use qubit_event_bus::spi::SpiSubscriptionRequest;
use qubit_event_bus::spi::TopicAddress;
use qubit_event_bus::spi::TransportPayload;
#[cfg(feature = "conformance")]
use qubit_event_bus::spi::conformance::AsyncConformanceHooks;
#[cfg(feature = "conformance")]
use qubit_event_bus::spi::conformance::run_async;
use qubit_id::Id;

use crate::support::manual_async::block_on;
use crate::support::manual_async::poll_once;

struct DeadlineLimitTimer {
    clock: Arc<ManualMonotonicClock>,
    max_deadline: Duration,
}

struct CountingFailureTimer {
    clock: Arc<ManualMonotonicClock>,
    calls: AtomicUsize,
}

struct GatedTimer {
    clock: Arc<ManualMonotonicClock>,
    registered: mpsc::Sender<()>,
    continue_registration: Mutex<mpsc::Receiver<()>>,
    calls: AtomicUsize,
    fail_registration: bool,
}

struct CountingClock {
    inner: ManualMonotonicClock,
    calls: StdAtomicUsize,
    sample_gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

struct CountingClockTimer {
    clock: Arc<CountingClock>,
    timer: ManualTimer,
    registered: Option<mpsc::Sender<()>>,
}

impl MonotonicClock for CountingClock {
    fn domain(&self) -> qubit_clock::ClockDomain {
        self.inner.domain()
    }

    fn now(&self) -> MonotonicInstant {
        self.calls.fetch_add(1, StdOrdering::SeqCst);
        let gate = self.sample_gate.lock().unwrap().take();
        if let Some((entered, resume)) = gate {
            entered.send(()).expect("test waits for clock sample");
            resume.recv().expect("test resumes clock sample");
        }
        self.inner.now()
    }

    fn new_timer(&self) -> Arc<dyn Timer> {
        self.inner.new_timer()
    }
}

impl Timer for CountingClockTimer {
    fn clock(&self) -> &dyn MonotonicClock {
        self.clock.as_ref()
    }

    fn at(&self, deadline: MonotonicInstant) -> Result<TimerFuture, TimeError> {
        if let Some(registered) = &self.registered {
            let _ = registered.send(());
        }
        self.timer.at(deadline)
    }
}

impl Timer for GatedTimer {
    fn clock(&self) -> &dyn MonotonicClock {
        self.clock.as_ref()
    }

    fn at(&self, deadline: MonotonicInstant) -> Result<TimerFuture, TimeError> {
        self.calls.relaxed().fetch_add(1);
        self.registered.send(()).map_err(|error| TimeError::TimerUnavailable {
            source: qubit_clock::TimerUnavailableError::BackendUnavailable {
                backend: "test",
                source: Box::new(std::io::Error::other(error.to_string())),
            },
        })?;
        self.continue_registration
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .map_err(|error| TimeError::TimerUnavailable {
                source: qubit_clock::TimerUnavailableError::BackendUnavailable {
                    backend: "test",
                    source: Box::new(std::io::Error::other(error.to_string())),
                },
            })?;
        if self.fail_registration {
            return Err(TimeError::TimerUnavailable {
                source: qubit_clock::TimerUnavailableError::BackendUnavailable {
                    backend: "test",
                    source: Box::new(std::io::Error::other("registration failed")),
                },
            });
        }
        ManualTimer::from_clock(&self.clock).at(deadline)
    }
}

impl Timer for CountingFailureTimer {
    fn clock(&self) -> &dyn MonotonicClock {
        self.clock.as_ref()
    }

    fn at(&self, _: MonotonicInstant) -> Result<TimerFuture, TimeError> {
        self.calls.relaxed().fetch_add(1);
        Err(TimeError::TimerUnavailable {
            source: qubit_clock::TimerUnavailableError::BackendUnavailable {
                backend: "test",
                source: Box::new(std::io::Error::other("registration failed")),
            },
        })
    }
}

impl Timer for DeadlineLimitTimer {
    fn clock(&self) -> &dyn MonotonicClock {
        self.clock.as_ref()
    }

    fn at(&self, deadline: MonotonicInstant) -> Result<TimerFuture, TimeError> {
        if deadline.elapsed_since_origin() > self.max_deadline {
            return Err(TimeError::InstantOverflow);
        }
        ManualTimer::from_clock(&self.clock).at(deadline)
    }
}

#[test]
fn test_async_local_delivers_and_settles_without_a_runtime_dependency() {
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::new().queue_capacity(2)))
        .expect("local event bus must be created from valid configuration");
    let topic = Topic::<String>::new("async.local.events").expect("static test topic must be valid");
    let subscription =
        block_on(bus.subscribe(
            SubscribeRequest::new("consumer", topic.clone()).expect("test subscription request must be valid"),
        ))
        .expect("async subscription must be created");
    let (sender, receiver) = mpsc::channel();
    let runner = thread::spawn(move || {
        block_on(subscription.run(move |delivery| {
            let _ = sender.send(delivery.payload().clone());
            async { Ok(()) }
        }))
    });

    let _ = block_on(
        bus.publish(PublishRequest::new(topic, "message".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    assert_eq!(
        "message",
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("expected test message must arrive before timeout")
    );
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
    runner
        .join()
        .expect("subscription runner thread must not panic")
        .expect("subscription run must finish without an error");
}

#[test]
fn test_async_local_settlement_rejects_token_from_distinct_receiver_with_same_id() {
    let config = LocalEventBusConfig::new().queue_capacity(1);
    let first_clock = Arc::new(CountingClock {
        inner: ManualMonotonicClock::new(),
        calls: StdAtomicUsize::new(0),
        sample_gate: Mutex::new(None),
    });
    let second_clock = Arc::new(CountingClock {
        inner: ManualMonotonicClock::new(),
        calls: StdAtomicUsize::new(0),
        sample_gate: Mutex::new(None),
    });
    let first_spi = Arc::new(
        AsyncLocalEventBusSpi::with_timer(
            &config,
            Arc::new(CountingClockTimer {
                clock: first_clock.clone(),
                timer: ManualTimer::from_clock(&first_clock.inner),
                registered: None,
            }),
        )
        .unwrap(),
    );
    let second_spi = Arc::new(
        AsyncLocalEventBusSpi::with_timer(
            &config,
            Arc::new(CountingClockTimer {
                clock: second_clock.clone(),
                timer: ManualTimer::from_clock(&second_clock.inner),
                registered: None,
            }),
        )
        .unwrap(),
    );
    let mut first = block_on(first_spi.subscribe(spi_request(81, "first", "identity"))).unwrap();
    let mut second = block_on(second_spi.subscribe(spi_request(81, "second", "identity"))).unwrap();
    let send = |spi: &AsyncLocalEventBusSpi, value: u32| {
        let _ = block_on(spi.publish(OutboundMessage::new(
            TopicAddress::new("identity").unwrap(),
            EventId::new(format!("event-{value}")).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            None,
            TransportPayload::Native(Arc::new(value.to_string())),
        )))
        .unwrap();
    };
    send(&first_spi, 1_u32);
    send(&second_spi, 2_u32);
    let ReceiveOutcome::Message(mut first_message) = block_on(first.receive(Duration::ZERO)).unwrap() else {
        panic!("first event")
    };
    let ReceiveOutcome::Message(mut second_message) = block_on(second.receive(Duration::ZERO)).unwrap() else {
        panic!("second event")
    };
    let old_token = first_message.take_settlement().unwrap();
    let own_token = second_message.take_settlement().unwrap();
    first_clock.calls.store(0, StdOrdering::SeqCst);
    second_clock.calls.store(0, StdOrdering::SeqCst);
    assert_eq!(
        "invalid_settlement_token",
        block_on(first.settle(&own_token, DeliveryDisposition::Retry))
            .unwrap_err()
            .kind()
    );
    assert_eq!(
        first_clock.calls.load(StdOrdering::SeqCst),
        0,
        "foreign same-ID Retry does not sample"
    );
    block_on(first.settle(&old_token, DeliveryDisposition::Accept)).unwrap();
    block_on(first.settle(&old_token, DeliveryDisposition::Accept)).unwrap();
    assert_eq!(
        first_clock.calls.load(StdOrdering::SeqCst),
        0,
        "first and duplicate Accept do not sample"
    );
    assert_eq!(
        "invalid_settlement_token",
        block_on(second.settle(&old_token, DeliveryDisposition::Accept))
            .unwrap_err()
            .kind()
    );
    assert_eq!(
        "invalid_settlement_token",
        block_on(second.settle(&old_token, DeliveryDisposition::Reject))
            .unwrap_err()
            .kind()
    );
    let PublishAcknowledgement::DestinationAdmissions(admissions) = block_on(second_spi.publish(OutboundMessage::new(
        TopicAddress::new("identity").unwrap(),
        EventId::new("event-3").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new("3".to_owned())),
    )))
    .unwrap() else {
        panic!("local provider reports admission")
    };
    assert!(
        matches!(admissions[0].status(), AdmissionStatus::Rejected(_)),
        "foreign settlement must not release capacity"
    );
    second_clock.calls.store(0, StdOrdering::SeqCst);
    block_on(second.settle(&own_token, DeliveryDisposition::Accept)).unwrap();
    block_on(second.settle(&own_token, DeliveryDisposition::Accept)).unwrap();
    assert_eq!(
        second_clock.calls.load(StdOrdering::SeqCst),
        0,
        "first and duplicate Accept do not sample"
    );
    assert_eq!(
        "invalid_settlement_token",
        block_on(second.settle(&own_token, DeliveryDisposition::Reject))
            .unwrap_err()
            .kind()
    );
    block_on(first.close()).unwrap();
    block_on(second.close()).unwrap();
}

#[test]
fn test_async_local_settlement_rejects_token_after_same_id_receiver_recreated() {
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new().queue_capacity(1)).unwrap());
    let mut old = block_on(spi.subscribe(spi_request(82, "old", "recreated-identity"))).unwrap();
    let send = |value: u32| {
        let _ = block_on(spi.publish(OutboundMessage::new(
            TopicAddress::new("recreated-identity").unwrap(),
            EventId::new(format!("event-{value}")).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            None,
            TransportPayload::Native(Arc::new(value.to_string())),
        )))
        .unwrap();
    };
    send(1_u32);
    let ReceiveOutcome::Message(mut message) = block_on(old.receive(Duration::ZERO)).unwrap() else {
        panic!("event")
    };
    let old_token = message.take_settlement().unwrap();
    block_on(old.settle(&old_token, DeliveryDisposition::Accept)).unwrap();
    block_on(old.settle(&old_token, DeliveryDisposition::Accept)).unwrap();
    block_on(old.close()).unwrap();
    let mut new = block_on(spi.subscribe(spi_request(82, "new", "recreated-identity"))).unwrap();
    send(2_u32);
    let ReceiveOutcome::Message(mut message) = block_on(new.receive(Duration::ZERO)).unwrap() else {
        panic!("new event")
    };
    let own_token = message.take_settlement().unwrap();
    assert_eq!(
        "invalid_settlement_token",
        block_on(new.settle(&old_token, DeliveryDisposition::Accept))
            .unwrap_err()
            .kind()
    );
    assert_eq!(
        "invalid_settlement_token",
        block_on(new.settle(&old_token, DeliveryDisposition::Reject))
            .unwrap_err()
            .kind()
    );
    let PublishAcknowledgement::DestinationAdmissions(admissions) = block_on(spi.publish(OutboundMessage::new(
        TopicAddress::new("recreated-identity").unwrap(),
        EventId::new("event-3").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new("3".to_owned())),
    )))
    .unwrap() else {
        panic!("local provider reports admission")
    };
    assert!(matches!(admissions[0].status(), AdmissionStatus::Rejected(_)));
    block_on(new.settle(&own_token, DeliveryDisposition::Accept)).unwrap();
    block_on(new.settle(&own_token, DeliveryDisposition::Accept)).unwrap();
    assert_eq!(
        "invalid_settlement_token",
        block_on(new.settle(&own_token, DeliveryDisposition::Reject))
            .unwrap_err()
            .kind()
    );
    block_on(new.close()).unwrap();
}

#[test]
fn test_async_local_reports_capacity_rejection_per_destination() {
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::new().queue_capacity(1)))
        .expect("local event bus must be created from valid configuration");
    let topic = Topic::<String>::new("async.local.capacity").expect("static test topic must be valid");
    let _subscription =
        block_on(bus.subscribe(
            SubscribeRequest::new("consumer", topic.clone()).expect("test subscription request must be valid"),
        ))
        .expect("async subscription must be created");

    let first =
        block_on(bus.publish(
            PublishRequest::new(topic.clone(), "first".to_owned()).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted");
    let second = block_on(
        bus.publish(PublishRequest::new(topic, "second".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");

    assert!(matches!(first.admission_outcome(), AdmissionOutcome::Accepted(_)));
    assert!(matches!(second.admission_outcome(), AdmissionOutcome::NoneAccepted(_)));
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_shutdown_separates_facade_and_provider_abandonment_counts() {
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::default()))
        .expect("local event bus must be created from valid configuration");
    let topic = Topic::<String>::new("async.local.shutdown-abandonment").expect("static test topic must be valid");
    let _subscription = block_on(
        bus.subscribe(
            SubscribeRequest::new("unstarted-shutdown-abandonment", topic.clone())
                .expect("test subscription request must be valid"),
        ),
    )
    .expect("async subscription must be created");
    let published = block_on(bus.publish(
        PublishRequest::new(topic, "queued-before-run".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(published.admission_outcome(), AdmissionOutcome::Accepted(_)));

    let report = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
    assert_eq!(ShutdownOutcome::Complete, report.outcome);
    assert_eq!(0, report.known_abandoned_deliveries);
    assert!(report.provider_may_have_abandoned_deliveries);
}

fn assert_async_pre_admission_error(error: &qubit_event_bus::error::SpiError, expected_kind: &str) {
    assert_eq!(expected_kind, error.kind());
    assert_eq!(Some(false), error.retryable());
    assert_eq!(PublishEffect::NotAccepted, error.publish_effect());
    assert!(matches!(
        error,
        qubit_event_bus::error::SpiError::Publish {
            effect: PublishEffect::NotAccepted,
            ..
        }
    ));
}

#[test]
fn test_async_local_delayed_publish_checks_rejections_before_timer() {
    let make_message = |topic: &str, id: &str, payload, delay| {
        OutboundMessage::new(
            TopicAddress::new(topic).unwrap(),
            EventId::new(id).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            delay,
            payload,
        )
    };
    let make_spi = |config| {
        let timer = Arc::new(CountingFailureTimer {
            clock: ManualMonotonicClock::new_shared(),
            calls: AtomicUsize::new(0),
        });
        let spi = AsyncLocalEventBusSpi::with_timer(&config, timer.clone()).unwrap();
        (spi, timer)
    };
    let delay = Some(Duration::from_secs(1));

    let (closed, closed_timer) = make_spi(LocalEventBusConfig::default());
    let _ = block_on(closed.shutdown(ShutdownMode::Immediate)).unwrap();
    let error = block_on(closed.publish(make_message(
        "closed.delayed",
        "closed-delayed",
        TransportPayload::Native(Arc::new(1_u32)),
        delay,
    )))
    .unwrap_err();
    assert_async_pre_admission_error(&error, "provider_closed");
    assert_eq!(0, closed_timer.calls.load_relaxed());

    let (conflict, conflict_timer) = make_spi(LocalEventBusConfig::new().queue_capacity(1));
    let mut receiver = block_on(conflict.subscribe(spi_request_with_type(
        9991,
        "typed",
        "typed.delayed",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let error = block_on(conflict.publish(make_message(
        "typed.delayed",
        "typed-delayed",
        TransportPayload::Native(Arc::new(String::from("wrong"))),
        delay,
    )))
    .unwrap_err();
    assert_async_pre_admission_error(&error, "topic_type_conflict");
    assert_eq!(0, conflict_timer.calls.load_relaxed());
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));

    let (weighted, weighted_timer) =
        make_spi(LocalEventBusConfig::new().max_total_outstanding_weight_bytes(NonZeroUsize::new(16).unwrap()));
    let mut receiver = block_on(weighted.subscribe(spi_request_with_type(
        9992,
        "weighted",
        "weighted.delayed",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let error = block_on(weighted.publish(make_message(
        "weighted.delayed",
        "weighted-delayed",
        TransportPayload::Native(Arc::new(3_u32)),
        delay,
    )))
    .unwrap_err();
    assert_async_pre_admission_error(&error, "missing_native_payload_weight");
    assert_eq!(0, weighted_timer.calls.load_relaxed());
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));

    let (valid, valid_timer) = make_spi(LocalEventBusConfig::new().queue_capacity(1));
    let mut receiver = block_on(valid.subscribe(spi_request_with_type(
        9993,
        "valid",
        "valid.delayed",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let error = block_on(valid.publish(make_message(
        "valid.delayed",
        "valid-delayed",
        TransportPayload::Native(Arc::new(4_u32)),
        delay,
    )))
    .unwrap_err();
    assert_async_pre_admission_error(&error, "timer_error");
    assert!(matches!(
        error,
        qubit_event_bus::error::SpiError::Publish { source, .. }
            if source.downcast_ref::<TimeError>().is_some_and(|e| matches!(e, TimeError::TimerUnavailable { .. }))
    ));
    assert_eq!(1, valid_timer.calls.load_relaxed());
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    let accepted = block_on(valid.publish(make_message(
        "valid.delayed",
        "valid-immediate",
        TransportPayload::Native(Arc::new(5_u32)),
        None,
    )))
    .unwrap();
    assert!(
        matches!(accepted, PublishAcknowledgement::DestinationAdmissions(admissions)
        if admissions.len() == 1 && admissions[0].status() == &AdmissionStatus::Accepted)
    );
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::Message(_)
    ));
}

#[test]
fn test_async_local_delayed_publish_rechecks_shutdown_after_timer_registration() {
    let clock = ManualMonotonicClock::new_shared();
    let (registered_tx, registered_rx) = mpsc::channel();
    let (continue_tx, continue_rx) = mpsc::channel();
    let timer = Arc::new(GatedTimer {
        clock,
        registered: registered_tx,
        continue_registration: Mutex::new(continue_rx),
        calls: AtomicUsize::new(0),
        fail_registration: false,
    });
    let spi = Arc::new(AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::default(), timer.clone()).unwrap());
    let mut receiver = block_on(spi.subscribe(spi_request_with_type(
        9994,
        "shutdown",
        "shutdown.during.timer",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let publish_spi = spi.clone();
    let publisher = thread::spawn(move || {
        block_on(publish_spi.publish(OutboundMessage::new(
            TopicAddress::new("shutdown.during.timer").unwrap(),
            EventId::new("shutdown-during-timer").unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            Some(Duration::from_secs(1)),
            TransportPayload::Native(Arc::new(7_u32)),
        )))
    });
    registered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("timer registration begins");
    assert_eq!(
        ShutdownOutcome::Complete,
        block_on(spi.shutdown(ShutdownMode::Immediate)).unwrap()
    );
    continue_tx.send(()).unwrap();
    let error = publisher.join().unwrap().unwrap_err();
    assert_async_pre_admission_error(&error, "provider_closed");
    assert_eq!(1, timer.calls.load_relaxed());
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::Closed
    ));
}

#[test]
fn test_async_local_graceful_reuses_cached_outcome_after_timer_error() {
    let clock = ManualMonotonicClock::new_shared();
    let (registered_tx, registered_rx) = mpsc::channel();
    let (continue_tx, continue_rx) = mpsc::channel();
    let timer = Arc::new(GatedTimer {
        clock,
        registered: registered_tx,
        continue_registration: Mutex::new(continue_rx),
        calls: AtomicUsize::new(0),
        fail_registration: true,
    });
    let spi = Arc::new(AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::default(), timer.clone()).unwrap());
    let mut receiver = block_on(spi.subscribe(spi_request_with_type(
        9995,
        "shutdown-race",
        "shutdown.timer-race",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let _ = block_on(spi.publish(OutboundMessage::new(
        TopicAddress::new("shutdown.timer-race").unwrap(),
        EventId::new("shutdown-timer-race").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(7_u32)),
    )))
    .unwrap();

    let graceful_spi = spi.clone();
    let graceful = thread::spawn(move || {
        block_on(graceful_spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(1),
        }))
    });
    registered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("graceful timer registration begins");
    assert_eq!(
        ShutdownOutcome::Complete,
        block_on(spi.shutdown(ShutdownMode::Immediate)).unwrap()
    );
    continue_tx.send(()).unwrap();
    assert_eq!(ShutdownOutcome::Complete, graceful.join().unwrap().unwrap());
    assert_eq!(
        ShutdownOutcome::Complete,
        block_on(spi.shutdown(ShutdownMode::Immediate)).unwrap()
    );
    assert_eq!(1, timer.calls.load_relaxed());
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::Closed
    ));

    let clock = ManualMonotonicClock::new_shared();
    let timer = Arc::new(CountingFailureTimer {
        clock: clock.clone(),
        calls: AtomicUsize::new(0),
    });
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::default(), timer.clone()).unwrap();
    let _receiver = block_on(spi.subscribe(spi_request_with_type(
        9996,
        "shutdown-error",
        "shutdown.timer-error",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let _ = block_on(spi.publish(OutboundMessage::new(
        TopicAddress::new("shutdown.timer-error").unwrap(),
        EventId::new("shutdown-timer-error").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(8_u32)),
    )))
    .unwrap();
    let error = block_on(spi.shutdown(ShutdownMode::Graceful {
        timeout: Duration::from_secs(1),
    }))
    .unwrap_err();
    assert!(matches!(
        error,
        qubit_event_bus::error::SpiError::Operation {
            kind: "timer_error",
            source,
            ..
        } if source.downcast_ref::<TimeError>().is_some_and(|error| matches!(error, TimeError::TimerUnavailable { .. }))
    ));
    assert_eq!(
        ShutdownOutcome::Complete,
        block_on(spi.shutdown(ShutdownMode::Immediate)).unwrap()
    );
    assert_eq!(1, timer.calls.load_relaxed());
}

#[test]
fn test_async_local_pre_admission_failures_report_not_accepted() {
    let make_message = |topic: &str, id: &str, payload, delay| {
        qubit_event_bus::spi::OutboundMessage::new(
            TopicAddress::new(topic).unwrap(),
            EventId::new(id).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            delay,
            payload,
        )
    };
    let spi = AsyncLocalEventBusSpi::new(&LocalEventBusConfig::default()).unwrap();
    let unsupported = make_message(
        "invalid.payload",
        "invalid-payload",
        TransportPayload::Encoded(EncodedPayload::new(
            Arc::from([1_u8, 2_u8]),
            ContentType::APPLICATION_OCTET_STREAM,
            None::<SchemaId>,
        )),
        None,
    );
    assert_async_pre_admission_error(
        &block_on(spi.publish(unsupported)).unwrap_err(),
        "unsupported_payload_mode",
    );
    let overflow = make_message(
        "invalid.delay",
        "invalid-delay",
        TransportPayload::Native(Arc::new(1_u32)),
        Some(Duration::MAX),
    );
    assert_async_pre_admission_error(&block_on(spi.publish(overflow)).unwrap_err(), "delay_deadline_overflow");

    let closed = AsyncLocalEventBusSpi::new(&LocalEventBusConfig::default()).unwrap();
    assert_eq!(
        ShutdownOutcome::Complete,
        block_on(closed.shutdown(ShutdownMode::Immediate)).unwrap()
    );
    let closed_message = make_message(
        "closed.topic",
        "closed-topic",
        TransportPayload::Native(Arc::new(1_u32)),
        None,
    );
    assert_async_pre_admission_error(
        &block_on(closed.publish(closed_message)).unwrap_err(),
        "provider_closed",
    );

    let weighted = AsyncLocalEventBusSpi::new(
        &LocalEventBusConfig::new().max_total_outstanding_weight_bytes(std::num::NonZeroUsize::new(16).unwrap()),
    )
    .unwrap();
    let missing_weight = make_message(
        "missing.weight",
        "missing-weight",
        TransportPayload::Native(Arc::new(1_u32)),
        None,
    );
    assert_async_pre_admission_error(
        &block_on(weighted.publish(missing_weight)).unwrap_err(),
        "missing_native_payload_weight",
    );

    let conflict_spi = AsyncLocalEventBusSpi::new(&LocalEventBusConfig::default()).unwrap();
    let mut first = block_on(conflict_spi.subscribe(spi_request_with_type(
        990,
        "first",
        "typed.publish",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let mut second = block_on(conflict_spi.subscribe(spi_request_with_type(
        991,
        "second",
        "typed.publish",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let conflict = make_message(
        "typed.publish",
        "typed-conflict",
        TransportPayload::Native(Arc::new(String::from("wrong type"))),
        None,
    );
    assert_async_pre_admission_error(
        &block_on(conflict_spi.publish(conflict)).unwrap_err(),
        "topic_type_conflict",
    );
    assert!(matches!(
        block_on(first.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    assert!(matches!(
        block_on(second.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));
}

#[test]
fn test_async_local_provider_attempt_counts_successful_receive_and_resets_on_republish() {
    let spi = AsyncLocalEventBusSpi::new(&LocalEventBusConfig::default()).unwrap();
    let mut subscription = block_on(spi.subscribe(spi_request_with_type(
        913,
        "async-provider-attempt",
        "async.provider.attempt",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    assert!(matches!(
        block_on(subscription.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::TimedOut
    ));
    let publish = || {
        OutboundMessage::new(
            TopicAddress::new("async.provider.attempt").unwrap(),
            EventId::new("async-event-91").unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            None,
            TransportPayload::Native(Arc::new(91_u32)),
        )
    };
    let _ = block_on(spi.publish(publish())).unwrap();

    let ReceiveOutcome::Message(mut first) = block_on(subscription.receive(Duration::ZERO)).unwrap() else {
        panic!("published event is available");
    };
    assert_eq!(Some(1), first.provider_attempt().map(NonZeroU32::get));
    let first_token = first.take_settlement().unwrap();
    block_on(subscription.settle(&first_token, DeliveryDisposition::Retry)).unwrap();
    block_on(subscription.settle(&first_token, DeliveryDisposition::Retry)).unwrap();

    let ReceiveOutcome::Message(mut second) = block_on(subscription.receive(Duration::ZERO)).unwrap() else {
        panic!("retried event is available");
    };
    assert_eq!(Some(2), second.provider_attempt().map(NonZeroU32::get));
    let second_token = second.take_settlement().unwrap();
    block_on(subscription.settle(&second_token, DeliveryDisposition::Retry)).unwrap();

    let ReceiveOutcome::Message(mut third) = block_on(subscription.receive(Duration::ZERO)).unwrap() else {
        panic!("second retry is available");
    };
    assert_eq!(Some(3), third.provider_attempt().map(NonZeroU32::get));
    block_on(subscription.settle(&third.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();

    let _ = block_on(spi.publish(publish())).unwrap();
    let ReceiveOutcome::Message(republished) = block_on(subscription.receive(Duration::ZERO)).unwrap() else {
        panic!("republished event is available");
    };
    assert_eq!(Some(1), republished.provider_attempt().map(NonZeroU32::get));
}

#[test]
fn test_async_local_provider_attempt_is_independent_for_fanout_copies() {
    let spi = AsyncLocalEventBusSpi::new(&LocalEventBusConfig::default()).unwrap();
    let mut first = block_on(spi.subscribe(spi_request_with_type(
        914,
        "async-fanout-first",
        "async.provider.fanout",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let mut second = block_on(spi.subscribe(spi_request_with_type(
        915,
        "async-fanout-second",
        "async.provider.fanout",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let message = OutboundMessage::new(
        TopicAddress::new("async.provider.fanout").unwrap(),
        EventId::new("async-fanout-event").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(92_u32)),
    );
    let _ = block_on(spi.publish(message)).unwrap();

    let ReceiveOutcome::Message(mut first_message) = block_on(first.receive(Duration::ZERO)).unwrap() else {
        panic!("first fanout copy is available");
    };
    assert_eq!(Some(1), first_message.provider_attempt().map(NonZeroU32::get));
    block_on(first.settle(&first_message.take_settlement().unwrap(), DeliveryDisposition::Retry)).unwrap();

    let ReceiveOutcome::Message(second_message) = block_on(second.receive(Duration::ZERO)).unwrap() else {
        panic!("second fanout copy is available");
    };
    assert_eq!(Some(1), second_message.provider_attempt().map(NonZeroU32::get));
    let ReceiveOutcome::Message(first_retry) = block_on(first.receive(Duration::ZERO)).unwrap() else {
        panic!("first fanout copy is retried independently");
    };
    assert_eq!(Some(2), first_retry.provider_attempt().map(NonZeroU32::get));
}

#[test]
fn test_async_local_total_capacity_counts_in_flight_until_terminal_settlement() {
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let first_topic = Topic::<String>::new("async.local.total-first").expect("static test topic must be valid");
    let second_topic = Topic::<String>::new("async.local.total-second").expect("static test topic must be valid");
    let mut first = block_on(spi.subscribe(spi_request(700, "first", "async.local.total-first")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(701, "second", "async.local.total-second")))
        .expect("async subscription must be created");

    let accepted = block_on(bus.publish(
        PublishRequest::new(first_topic.clone(), "one".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(accepted.admission_outcome(), AdmissionOutcome::Accepted(_)));
    let rejected = block_on(bus.publish(
        PublishRequest::new(second_topic.clone(), "two".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(
        rejected.admission_outcome(),
        AdmissionOutcome::NoneAccepted(_)
    ));

    let ReceiveOutcome::Message(mut message) =
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("accepted message is available for settlement");
    };
    let token = message
        .take_settlement()
        .expect("message must carry its expected settlement token");
    block_on(first.settle(&token, DeliveryDisposition::Retry)).expect("local settlement operation must succeed");
    let rejected = block_on(bus.publish(
        PublishRequest::new(second_topic.clone(), "three".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(
        rejected.admission_outcome(),
        AdmissionOutcome::NoneAccepted(_)
    ));

    let ReceiveOutcome::Message(mut retried) =
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("retried message remains available");
    };
    block_on(
        first.settle(
            &retried
                .take_settlement()
                .expect("message must carry its expected settlement token"),
            DeliveryDisposition::Accept,
        ),
    )
    .expect("local settlement operation must succeed");
    let accepted = block_on(bus.publish(
        PublishRequest::new(second_topic.clone(), "four".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(accepted.admission_outcome(), AdmissionOutcome::Accepted(_)));

    let ReceiveOutcome::Message(mut second_message) =
        block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("accepted message is available for rejection");
    };
    block_on(
        second.settle(
            &second_message
                .take_settlement()
                .expect("message must carry its expected settlement token"),
            DeliveryDisposition::Reject,
        ),
    )
    .expect("local settlement operation must succeed");
    let accepted = block_on(
        bus.publish(
            PublishRequest::new(first_topic.clone(), "after-reject".to_owned())
                .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    assert!(matches!(accepted.admission_outcome(), AdmissionOutcome::Accepted(_)));

    block_on(first.close()).expect("local receiver close must complete");
    let accepted = block_on(bus.publish(
        PublishRequest::new(second_topic, "after-close".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(accepted.admission_outcome(), AdmissionOutcome::Accepted(_)));
    block_on(second.close()).expect("local receiver close must complete");
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_drop_racing_publish_releases_capacity_after_close() {
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let first_topic = Topic::<String>::new("async.local.drop-publish-first").expect("static test topic must be valid");
    let second_topic =
        Topic::<String>::new("async.local.drop-publish-second").expect("static test topic must be valid");
    let first = block_on(spi.subscribe(spi_request(702, "first", "async.local.drop-publish-first")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(703, "second", "async.local.drop-publish-second")))
        .expect("async subscription must be created");
    let _ = block_on(bus.publish(
        PublishRequest::new(first_topic.clone(), "occupy".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");

    let blocked = block_on(
        bus.publish(
            PublishRequest::new(second_topic.clone(), "publish-before-drop".to_owned())
                .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    assert!(matches!(blocked.admission_outcome(), AdmissionOutcome::NoneAccepted(_)));
    drop(first);
    let unblocked = block_on(
        bus.publish(
            PublishRequest::new(second_topic.clone(), "drop-before-publish".to_owned())
                .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    assert!(matches!(unblocked.admission_outcome(), AdmissionOutcome::Accepted(_)));
    let ReceiveOutcome::Message(mut ordered) = block_on(second.receive(Duration::ZERO)).expect("receive") else {
        panic!("drop-before-publish event is available");
    };
    block_on(second.settle(
        &ordered.take_settlement().expect("settlement token"),
        DeliveryDisposition::Accept,
    ))
    .expect("settlement succeeds");

    let racing_first = block_on(spi.subscribe(spi_request(705, "racing-first", "async.local.drop-publish-first")))
        .expect("async subscription must be created");
    let occupied = block_on(bus.publish(
        PublishRequest::new(first_topic, "occupy-again".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(occupied.admission_outcome(), AdmissionOutcome::Accepted(_)));
    let barrier = Arc::new(Barrier::new(3));
    let (ready_tx, ready_rx) = mpsc::channel();
    let drop_barrier = Arc::clone(&barrier);
    let drop_ready = ready_tx.clone();
    let dropper = thread::spawn(move || {
        drop_ready.send(()).expect("main thread waits for drop worker");
        drop_barrier.wait();
        drop(racing_first);
    });
    let publish_barrier = Arc::clone(&barrier);
    let publish_ready = ready_tx;
    let worker_bus = bus.clone();
    let worker_topic = second_topic.clone();
    let publisher = thread::spawn(move || {
        publish_ready.send(()).expect("main thread waits for publish worker");
        publish_barrier.wait();
        block_on(worker_bus.publish(
            PublishRequest::new(worker_topic, "racing".to_owned()).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted")
    });
    ready_rx.recv().expect("drop worker is ready");
    ready_rx.recv().expect("publish worker is ready");
    barrier.wait();
    dropper.join().expect("drop worker must not panic");
    let raced = publisher.join().expect("publish worker must not panic");
    match raced.admission_outcome() {
        AdmissionOutcome::Accepted(_) => {
            let ReceiveOutcome::Message(mut message) =
                block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome")
            else {
                panic!("racing accepted message remains available");
            };
            block_on(
                second.settle(
                    &message
                        .take_settlement()
                        .expect("message must carry its expected settlement token"),
                    DeliveryDisposition::Accept,
                ),
            )
            .expect("local settlement operation must succeed");
        }
        AdmissionOutcome::NoneAccepted(_) => {}
        other => panic!("drop/publish race returned an unsupported admission result: {other:?}"),
    }
    let after_close = block_on(bus.publish(
        PublishRequest::new(second_topic, "after-close".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(after_close.admission_outcome(), AdmissionOutcome::Accepted(_)));
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_settlement_racing_shutdown_never_leaks_budget() {
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let topic = Topic::<String>::new("async.local.settle-shutdown-race").expect("static test topic must be valid");
    let mut receiver = block_on(spi.subscribe(spi_request(704, "race", "async.local.settle-shutdown-race")))
        .expect("async subscription must be created");
    let _ = block_on(
        bus.publish(PublishRequest::new(topic, "racing".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    let ReceiveOutcome::Message(mut message) =
        block_on(receiver.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("accepted message is available for settlement");
    };
    let token = message
        .take_settlement()
        .expect("message must carry its expected settlement token");
    let barrier = Arc::new(Barrier::new(3));
    let settle_barrier = Arc::clone(&barrier);
    let settle = thread::spawn(move || {
        settle_barrier.wait();
        block_on(receiver.settle(&token, DeliveryDisposition::Accept))
    });
    let shutdown_barrier = Arc::clone(&barrier);
    let shutdown_spi = Arc::clone(&spi);
    let shutdown = thread::spawn(move || {
        shutdown_barrier.wait();
        block_on(shutdown_spi.shutdown(ShutdownMode::Immediate))
    });
    barrier.wait();

    let _ = settle.join().expect("worker thread must not panic");
    assert_eq!(
        ShutdownOutcome::Complete,
        shutdown
            .join()
            .expect("shutdown worker thread must not panic")
            .expect("immediate shutdown must complete successfully")
    );
}

#[test]
fn test_async_local_settlement_samples_clock_only_for_first_valid_retry() {
    let clock = Arc::new(CountingClock {
        inner: ManualMonotonicClock::new(),
        calls: StdAtomicUsize::new(0),
        sample_gate: Mutex::new(None),
    });
    let timer: Arc<dyn Timer> = Arc::new(CountingClockTimer {
        clock: clock.clone(),
        timer: ManualTimer::from_clock(&clock.inner),
        registered: None,
    });
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::with_timer(&config, timer).expect("counting timer accepted"));
    let mut receiver = block_on(spi.subscribe(spi_request(705, "retry-clock", "async.local.retry-clock")))
        .expect("subscription created");
    let bus = AsyncEventBus::from_spi(ProviderId::new("local").expect("provider ID"), spi.clone())
        .expect("provider capabilities valid");
    let topic = Topic::<String>::new("async.local.retry-clock").expect("topic");
    let _ = block_on(bus.publish(PublishRequest::new(topic, "retry once".to_owned()).expect("publish request")))
        .expect("event admitted");
    let outcome = block_on(receiver.receive(Duration::ZERO)).expect("receive succeeds");
    let ReceiveOutcome::Message(mut message) = outcome else {
        panic!("expected message");
    };
    let token = message.take_settlement().expect("settlement token");
    clock.calls.store(0, StdOrdering::SeqCst);
    block_on(receiver.settle(&token, DeliveryDisposition::Retry)).expect("retry succeeds");
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        1,
        "first valid retry samples once"
    );
    block_on(receiver.settle(&token, DeliveryDisposition::Retry)).expect("duplicate retry is idempotent");
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        1,
        "duplicate retry does not resample"
    );
    let outcome = block_on(receiver.receive(Duration::ZERO)).expect("retried message is received");
    let ReceiveOutcome::Message(mut retried) = outcome else {
        panic!("expected retried message");
    };
    let retried_token = retried.take_settlement().expect("retried token");
    clock.calls.store(0, StdOrdering::SeqCst);
    block_on(receiver.settle(&retried_token, DeliveryDisposition::Accept)).expect("accept succeeds");
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        0,
        "terminal settlement does not sample"
    );
    block_on(receiver.settle(&retried_token, DeliveryDisposition::Accept)).expect("duplicate accept succeeds");
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        0,
        "duplicate accept does not sample"
    );
    let topic = Topic::<String>::new("async.local.retry-clock").expect("topic");
    let _ = block_on(bus.publish(PublishRequest::new(topic, "reject once".to_owned()).expect("publish request")))
        .expect("event admitted");
    let outcome = block_on(receiver.receive(Duration::ZERO)).expect("receive succeeds");
    let ReceiveOutcome::Message(mut rejected) = outcome else {
        panic!("expected message");
    };
    let rejected_token = rejected.take_settlement().expect("settlement token");
    clock.calls.store(0, StdOrdering::SeqCst);
    block_on(receiver.settle(&rejected_token, DeliveryDisposition::Reject)).expect("reject succeeds");
    assert_eq!(clock.calls.load(StdOrdering::SeqCst), 0, "first reject does not sample");
    block_on(receiver.settle(&rejected_token, DeliveryDisposition::Reject)).expect("duplicate reject succeeds");
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        0,
        "duplicate reject does not sample"
    );
    assert!(block_on(receiver.settle(&rejected_token, DeliveryDisposition::Retry)).is_err());
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        0,
        "conflicting disposition does not sample"
    );
    assert!(block_on(receiver.settle(&rejected_token, DeliveryDisposition::Accept)).is_err());
    assert_eq!(
        clock.calls.load(StdOrdering::SeqCst),
        0,
        "second conflicting disposition does not sample"
    );
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("shutdown succeeds");
}

#[test]
fn test_async_local_retry_sampling_revalidates_after_shutdown() {
    let clock = Arc::new(CountingClock {
        inner: ManualMonotonicClock::new(),
        calls: StdAtomicUsize::new(0),
        sample_gate: Mutex::new(None),
    });
    let (timer_registered_tx, timer_registered_rx) = mpsc::channel();
    let timer: Arc<dyn Timer> = Arc::new(CountingClockTimer {
        clock: clock.clone(),
        timer: ManualTimer::from_clock(&clock.inner),
        registered: Some(timer_registered_tx),
    });
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::with_timer(&config, timer).expect("counting timer accepted"));
    let mut receiver = block_on(spi.subscribe(spi_request(706, "retry-race", "async.local.retry-race")))
        .expect("subscription created");
    let wake_receiver = block_on(spi.subscribe(spi_request(707, "wake-race", "async.local.retry-race")))
        .expect("wake subscription created");
    let bus = AsyncEventBus::from_spi(ProviderId::new("local").expect("provider ID"), spi.clone())
        .expect("provider capabilities valid");
    let topic = Topic::<String>::new("async.local.retry-race").expect("topic");
    let _ = block_on(bus.publish(PublishRequest::new(topic, "racing retry".to_owned()).expect("publish request")))
        .expect("event admitted");
    let ReceiveOutcome::Message(mut message) = block_on(receiver.receive(Duration::ZERO)).expect("receive") else {
        panic!("expected message");
    };
    let token = message.take_settlement().expect("settlement token");
    let wake_thread = thread::spawn(move || {
        let mut wake_receiver = wake_receiver;
        let future = wake_receiver.receive(Duration::from_secs(60));
        block_on(future)
    });
    timer_registered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("wake receiver registered its pending timer");
    clock.calls.store(0, StdOrdering::SeqCst);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    *clock.sample_gate.lock().unwrap() = Some((entered_tx, resume_rx));
    let (settled_tx, settled_rx) = mpsc::channel();
    let settlement = thread::spawn(move || {
        let result = block_on(receiver.settle(&token, DeliveryDisposition::Retry));
        settled_tx
            .send((result.map_err(|error| error.kind().to_owned()), receiver))
            .unwrap();
    });
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("Retry reached blocked clock sample");
    assert_eq!(clock.calls.load(StdOrdering::SeqCst), 1);
    let topic = Topic::<String>::new("async.local.retry-race").expect("topic");
    let full = block_on(bus.publish(PublishRequest::new(topic, "must remain reserved".to_owned()).expect("publish")))
        .expect("publish returns admission rejection");
    assert!(matches!(full.admission_outcome(), AdmissionOutcome::NoneAccepted(_)));
    let shutdown = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("shutdown succeeds during sample");
    assert_eq!(shutdown, ShutdownOutcome::Complete);
    resume_tx.send(()).expect("release blocked clock sample");
    let (settle_result, mut receiver) = settled_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("settlement completes");
    assert_eq!(settle_result, Err("invalid_settlement_token".to_owned()),);
    settlement.join().expect("settlement worker does not panic");
    assert!(matches!(
        wake_thread.join().expect("pending receive wakes"),
        Ok(ReceiveOutcome::Closed)
    ));
    assert!(
        matches!(
            block_on(receiver.receive(Duration::ZERO)).expect("closed receiver reports outcome"),
            ReceiveOutcome::Closed,
        ),
        "Retry cannot resurrect a delivery after shutdown cleared it",
    );
}

#[test]
fn test_async_local_is_registered_in_the_async_provider_catalog() {
    let registry = AsyncEventBusRegistry::with_local().expect("local async provider registry must be constructed");
    assert_eq!(
        vec!["local"],
        registry.provider_ids().iter().map(|id| id.as_str()).collect::<Vec<_>>()
    );
    let config = EventBusConfig::default().with_provider_options(LocalEventBusConfig::new().provider_options());
    let bus = block_on(registry.create(&config)).expect("configured registry must create an event bus");
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_registry_rejects_invalid_local_configuration() {
    let registry = AsyncEventBusRegistry::with_local().expect("local async provider registry must be constructed");
    let config = EventBusConfig::default()
        .with_provider_options(LocalEventBusConfig::new().queue_capacity(0).provider_options());
    assert!(block_on(registry.create(&config)).is_err());
    let unknown_option =
        EventBusConfig::default().with_provider_options([(String::from("unknown.option"), String::from("1"))].into());
    assert!(block_on(registry.create(&unknown_option)).is_err());
}

#[test]
fn test_async_local_rejects_duplicate_and_type_conflicting_subscriptions() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let active = block_on(spi.subscribe(spi_request(31, "duplicate", "async.local.conflict")))
        .expect("async subscription must be created");
    let same_subscriber = block_on(spi.subscribe(spi_request(32, "duplicate", "async.local.conflict")))
        .expect("distinct subscription instances may share a logical subscriber ID");
    assert!(block_on(spi.subscribe(spi_request(31, "elsewhere", "async.local.other-topic"))).is_err());
    let type_conflict = SpiSubscriptionRequest::new(
        Id::new(33),
        TopicAddress::new("async.local.conflict").expect("static SPI topic address must be valid"),
        SubscriberId::new("different").expect("static subscriber ID must be valid"),
        None,
        SubscriptionDurability::Ephemeral,
        StartPosition::New,
        ProviderOptions::default(),
        TypeId::of::<u32>(),
    );
    assert!(block_on(spi.subscribe(type_conflict)).is_err());
    drop(active);
    drop(same_subscriber);
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_with_timer_rejects_zero_limits() {
    for config in [
        LocalEventBusConfig::new().queue_capacity(0),
        LocalEventBusConfig::new().max_total_outstanding(0),
    ] {
        match AsyncLocalEventBusSpi::with_timer(&config, Arc::new(StdTimer::new())) {
            Err(ConfigurationError::InvalidField { .. }) => {}
            Err(error) => panic!("expected invalid configuration, got {error}"),
            Ok(_) => panic!("zero capacities must be rejected at construction"),
        }
    }
}

#[test]
fn test_async_local_deadline_timer_limit_rejects_before_admission() {
    let clock = ManualMonotonicClock::new_shared();
    let timer = DeadlineLimitTimer {
        clock: clock.clone(),
        max_deadline: Duration::from_secs(1),
    };
    let spi =
        AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new().queue_capacity(1), Arc::new(timer)).unwrap();
    let mut receiver = block_on(spi.subscribe(spi_request_with_type(
        9901,
        "deadline-limit",
        "async.local.deadline-limit",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let make_message = |id: &str, delay| {
        OutboundMessage::new(
            TopicAddress::new("async.local.deadline-limit").unwrap(),
            EventId::new(id).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            delay,
            TransportPayload::Native(Arc::new(41_u32)),
        )
    };

    let error = block_on(spi.publish(make_message("too-late", Some(Duration::from_secs(2))))).unwrap_err();
    assert_async_pre_admission_error(&error, "delay_deadline_overflow");
    assert!(matches!(
        &error,
        qubit_event_bus::error::SpiError::Publish { source, .. }
            if source.downcast_ref::<TimeError>().is_some_and(|e| matches!(e, TimeError::InstantOverflow))
    ));

    let accepted = block_on(spi.publish(make_message("immediate-after-rejection", None))).unwrap();
    assert!(
        matches!(accepted, PublishAcknowledgement::DestinationAdmissions(admissions)
        if admissions.len() == 1 && admissions[0].status() == &AdmissionStatus::Accepted)
    );
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).unwrap(),
        ReceiveOutcome::Message(_)
    ));
}

#[test]
fn test_async_local_deadline_overflow_preserves_ready_and_closed_priority() {
    let clock = ManualMonotonicClock::new_shared();
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new(), Arc::new(ManualTimer::from_clock(&clock)))
        .unwrap();
    let mut ready = block_on(spi.subscribe(spi_request_with_type(
        9902,
        "ready",
        "async.local.deadline-ready",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let message = OutboundMessage::new(
        TopicAddress::new("async.local.deadline-ready").unwrap(),
        EventId::new("ready-before-overflow").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        None,
        TransportPayload::Native(Arc::new(42_u32)),
    );
    let _acknowledgement = block_on(spi.publish(message)).unwrap();
    clock.advance(Duration::MAX - Duration::from_secs(1)).unwrap();
    assert!(matches!(
        block_on(ready.receive(Duration::from_secs(2))).unwrap(),
        ReceiveOutcome::Message(_)
    ));

    let mut empty = block_on(spi.subscribe(spi_request_with_type(
        9903,
        "empty",
        "async.local.deadline-empty",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    let error = match block_on(empty.receive(Duration::from_secs(2))) {
        Err(error) => error,
        Ok(_) => panic!("deadline overflow must be returned when the empty receiver needs to wait"),
    };
    assert!(matches!(
        error,
        qubit_event_bus::error::SpiError::Operation { kind: "timer_error", source, .. }
            if source.downcast_ref::<TimeError>().is_some_and(|e| matches!(e, TimeError::InstantOverflow))
    ));

    let mut closed = block_on(spi.subscribe(spi_request_with_type(
        9904,
        "closed",
        "async.local.deadline-closed",
        TypeId::of::<u32>(),
    )))
    .unwrap();
    block_on(closed.close()).unwrap();
    assert!(matches!(
        block_on(closed.receive(Duration::from_secs(2))).unwrap(),
        ReceiveOutcome::Closed
    ));
}

#[test]
fn test_async_local_deadline_std_timer_boundary_matches_registration_result() {
    let timer = Arc::new(StdTimer::new());
    let now = timer.clock().now();
    let delay = Duration::MAX
        .checked_sub(now.elapsed_since_origin())
        .and_then(|remaining| remaining.checked_sub(Duration::from_secs(2)))
        .expect("standard clock elapsed time leaves room for the boundary deadline");
    let deadline = now.checked_add(delay).unwrap();
    let registration = timer.at(deadline);
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new(), timer).unwrap();
    let message = OutboundMessage::new(
        TopicAddress::new("async.local.std-deadline-boundary").unwrap(),
        EventId::new("std-deadline-boundary").unwrap(),
        SystemTime::UNIX_EPOCH,
        Headers::new(),
        None,
        Some(delay),
        TransportPayload::Native(Arc::new(43_u32)),
    );

    match registration {
        Err(TimeError::InstantOverflow) => {
            let error = block_on(spi.publish(message)).unwrap_err();
            assert_async_pre_admission_error(&error, "delay_deadline_overflow");
            assert!(matches!(
                error,
                qubit_event_bus::error::SpiError::Publish { source, .. }
                    if source.downcast_ref::<TimeError>().is_some_and(|e| matches!(e, TimeError::InstantOverflow))
            ));
        }
        Err(error) => panic!("unexpected standard timer registration error: {error}"),
        Ok(future) => {
            drop(future);
            let result = block_on(spi.publish(message));
            if let Err(error) = result {
                assert_eq!("delay_deadline_overflow", error.kind());
                assert_eq!(PublishEffect::NotAccepted, error.publish_effect());
            }
        }
    }
}

#[test]
fn test_manual_clock_controls_finite_receive_deadline() {
    let clock = ManualMonotonicClock::new();
    let timer: Arc<dyn Timer> = Arc::new(ManualTimer::from_clock(&clock));
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new(), timer)
        .expect("manual timer provider must be created");
    let mut receiver = block_on(spi.subscribe(spi_request_with_type(
        81,
        "manual-clock",
        "async.local.manual-clock-timeout",
        TypeId::of::<u32>(),
    )))
    .expect("subscription must be created");
    let mut receive = std::pin::pin!(receiver.receive(Duration::from_secs(3_600)));
    assert!(poll_once(receive.as_mut()).is_pending());
    clock.advance(Duration::from_secs(3_599)).expect("clock advances");
    assert!(poll_once(receive.as_mut()).is_pending());
    clock
        .advance(Duration::from_secs(1))
        .expect("clock advances to deadline");
    assert!(matches!(
        poll_once(receive.as_mut()),
        Poll::Ready(Ok(ReceiveOutcome::TimedOut))
    ));
}

#[test]
fn test_manual_clock_controls_delayed_async_local_delivery() {
    struct NotificationCounter(AtomicUsize);

    impl Wake for NotificationCounter {
        fn wake(self: Arc<Self>) {
            self.0.relaxed().fetch_add(1);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.relaxed().fetch_add(1);
        }
    }

    let clock = ManualMonotonicClock::new();
    let timer: Arc<dyn Timer> = Arc::new(ManualTimer::from_clock(&clock));
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new(), timer)
        .expect("manual timer provider must be created");
    let mut receiver = block_on(spi.subscribe(spi_request_with_type(
        82,
        "manual-delay",
        "async.local.manual-clock-delay",
        TypeId::of::<u32>(),
    )))
    .expect("subscription must be created");
    let topic = TopicAddress::new("async.local.manual-clock-delay").expect("topic");
    let message = OutboundMessage::new(
        topic,
        EventId::new("manual-delay-event").expect("event ID"),
        SystemTime::UNIX_EPOCH,
        Headers::default(),
        None,
        Some(Duration::from_secs(7_200)),
        TransportPayload::Native(Arc::new(42_u32)),
    );
    let _ = block_on(spi.publish(message)).expect("delayed message is admitted");
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).expect("poll"),
        ReceiveOutcome::TimedOut
    ));
    let mut finite = Box::pin(receiver.receive(Duration::from_secs(3_600)));
    let finite_notifications = Arc::new(NotificationCounter(AtomicUsize::new(0)));
    let finite_waker = Waker::from(Arc::clone(&finite_notifications));
    let mut finite_context = Context::from_waker(&finite_waker);
    assert!(Future::poll(finite.as_mut(), &mut finite_context).is_pending());
    let finite_baseline = finite_notifications.0.load_relaxed();
    clock
        .advance(Duration::from_secs(3_599))
        .expect("clock advances before receive deadline");
    assert_eq!(
        finite_baseline,
        finite_notifications.0.load_relaxed(),
        "finite receive must not be notified before its timeout"
    );
    clock
        .advance(Duration::from_secs(1))
        .expect("clock advances to receive deadline");
    assert!(
        finite_notifications.0.load_relaxed() > finite_baseline,
        "finite receive must be notified before it is polled again"
    );
    assert!(matches!(
        Future::poll(finite.as_mut(), &mut finite_context),
        Poll::Ready(Ok(ReceiveOutcome::TimedOut))
    ));
    drop(finite);
    drop(finite_waker);
    drop(finite_notifications);
    let mut receive = Box::pin(receiver.receive(Duration::MAX));
    let delivery_notifications = Arc::new(NotificationCounter(AtomicUsize::new(0)));
    let delivery_waker = Waker::from(Arc::clone(&delivery_notifications));
    let mut delivery_context = Context::from_waker(&delivery_waker);
    assert!(Future::poll(receive.as_mut(), &mut delivery_context).is_pending());
    let delivery_baseline = delivery_notifications.0.load_relaxed();
    clock
        .advance(Duration::from_secs(3_599))
        .expect("clock advances before delivery time");
    assert_eq!(
        delivery_baseline,
        delivery_notifications.0.load_relaxed(),
        "indefinite receive must not be notified before delivery"
    );
    clock
        .advance(Duration::from_secs(1))
        .expect("clock advances to delivery time");
    assert!(
        delivery_notifications.0.load_relaxed() > delivery_baseline,
        "indefinite receive must be notified before it is polled again"
    );
    let Poll::Ready(Ok(ReceiveOutcome::Message(message))) = Future::poll(receive.as_mut(), &mut delivery_context)
    else {
        panic!("event is delivered at its injected-clock deadline");
    };
    drop(receive);
    assert!(
        matches!(message.payload(), TransportPayload::Native(payload) if payload.downcast_ref::<u32>() == Some(&42))
    );
}

#[test]
fn test_manual_clock_controls_finite_graceful_shutdown() {
    let clock = ManualMonotonicClock::new();
    let timer: Arc<dyn Timer> = Arc::new(ManualTimer::from_clock(&clock));
    let spi = AsyncLocalEventBusSpi::with_timer(&LocalEventBusConfig::new(), timer)
        .expect("manual timer provider must be created");
    let _receiver = block_on(spi.subscribe(spi_request_with_type(
        83,
        "manual-shutdown",
        "async.local.manual-clock-shutdown",
        TypeId::of::<u32>(),
    )))
    .expect("subscription must be created");
    let message = OutboundMessage::new(
        TopicAddress::new("async.local.manual-clock-shutdown").expect("topic"),
        EventId::new("manual-shutdown-event").expect("event ID"),
        SystemTime::UNIX_EPOCH,
        Headers::default(),
        None,
        None,
        TransportPayload::Native(Arc::new(7_u32)),
    );
    let _ = block_on(spi.publish(message)).expect("message is admitted");
    let mut shutdown = std::pin::pin!(spi.shutdown(ShutdownMode::Graceful {
        timeout: Duration::from_secs(3_600),
    }));
    assert!(poll_once(shutdown.as_mut()).is_pending());
    clock
        .advance(Duration::from_secs(3_600))
        .expect("clock advances to shutdown deadline");
    assert!(matches!(
        poll_once(shutdown.as_mut()),
        Poll::Ready(Ok(ShutdownOutcome::TimedOut))
    ));
    assert_eq!(
        ShutdownOutcome::TimedOut,
        block_on(spi.shutdown(ShutdownMode::Immediate)).expect("cached result is returned")
    );
}

#[test]
fn test_async_local_topic_index_preserves_fanout_and_removes_closed_routes() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi,
    )
    .expect("valid provider capabilities");
    let topic = Topic::<String>::new("async.local.topic-index").expect("static test topic must be valid");
    let cold = Topic::<String>::new("async.local.cold-index").expect("static test topic must be valid");
    let mut first = block_on(
        bus.subscribe(SubscribeRequest::new("same", topic.clone()).expect("test subscription request must be valid")),
    )
    .expect("async subscription must be created");
    let second = block_on(
        bus.subscribe(SubscribeRequest::new("same", topic.clone()).expect("test subscription request must be valid")),
    )
    .expect("async subscription must be created");
    let _cold =
        block_on(bus.subscribe(SubscribeRequest::new("cold", cold).expect("test subscription request must be valid")))
            .expect("async subscription must be created");

    let receipt = block_on(
        bus.publish(PublishRequest::new(topic.clone(), "one".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    let PublishAcknowledgement::DestinationAdmissions(admissions) = receipt.acknowledgement() else {
        panic!("local provider reports per-subscription admissions");
    };
    assert_eq!(2, admissions.len());

    block_on(first.close()).expect("local receiver close must complete");
    let receipt = block_on(
        bus.publish(PublishRequest::new(topic, "two".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    let PublishAcknowledgement::DestinationAdmissions(admissions) = receipt.acknowledgement() else {
        panic!("local provider reports per-subscription admissions");
    };
    assert_eq!(1, admissions.len());
    drop(second);
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_admission_rotates_after_settlement() {
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut later = block_on(spi.subscribe(spi_request(22, "later", "async.local.ordered-budget")))
        .expect("async subscription must be created");
    let mut earlier = block_on(spi.subscribe(spi_request(11, "earlier", "async.local.ordered-budget")))
        .expect("async subscription must be created");
    let topic = Topic::<String>::new("async.local.ordered-budget").expect("static test topic must be valid");

    for (round, expected_id) in [11_u64, 22, 11, 22, 11, 22].into_iter().enumerate() {
        let receipt = block_on(bus.publish(
            PublishRequest::new(topic.clone(), format!("round-{round}")).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted");
        let PublishAcknowledgement::DestinationAdmissions(admissions) = receipt.acknowledgement() else {
            panic!("local provider reports per-subscription admissions");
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
        assert!(
            admissions
                .iter()
                .any(|a| a.subscription_id().value() != expected_id
                    && matches!(a.status(), AdmissionStatus::Rejected(_)))
        );
        let (receiver, other) = if expected_id == 11 {
            (&mut earlier, &mut later)
        } else {
            (&mut later, &mut earlier)
        };
        let ReceiveOutcome::Message(mut message) =
            block_on(receiver.receive(Duration::ZERO)).expect("accepted target receives its event")
        else {
            panic!("accepted target must receive its event");
        };
        assert!(matches!(
            block_on(other.receive(Duration::ZERO)).expect("rejected target has no event"),
            ReceiveOutcome::TimedOut
        ));
        block_on(
            receiver.settle(
                &message
                    .take_settlement()
                    .expect("message must carry its expected settlement token"),
                DeliveryDisposition::Accept,
            ),
        )
        .expect("local settlement operation must succeed");
    }
    block_on(earlier.close()).expect("local receiver close must complete");
    block_on(later.close()).expect("local receiver close must complete");
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_admission_rotates_three_targets() {
    let config = LocalEventBusConfig::new().max_total_outstanding(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut first = block_on(spi.subscribe(spi_request(11, "first", "async.local.rotate-three")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(22, "second", "async.local.rotate-three")))
        .expect("async subscription must be created");
    let mut third = block_on(spi.subscribe(spi_request(33, "third", "async.local.rotate-three")))
        .expect("async subscription must be created");
    let topic = Topic::<String>::new("async.local.rotate-three").expect("static test topic must be valid");

    for (round, expected_id) in [11_u64, 22, 33, 11, 22, 33].into_iter().enumerate() {
        let receipt = block_on(bus.publish(
            PublishRequest::new(topic.clone(), format!("round-{round}")).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted");
        let PublishAcknowledgement::DestinationAdmissions(admissions) = receipt.acknowledgement() else {
            panic!("local provider reports per-subscription admissions");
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
        let receiver: &mut dyn AsyncEventSubscriptionSpi = match expected_id {
            11 => first.as_mut(),
            22 => second.as_mut(),
            33 => third.as_mut(),
            _ => unreachable!(),
        };
        let ReceiveOutcome::Message(mut message) = block_on(receiver.receive(Duration::ZERO)).expect("receive") else {
            panic!("accepted target must receive its event");
        };
        block_on(
            receiver.settle(
                &message
                    .take_settlement()
                    .expect("accepted delivery has a settlement token"),
                DeliveryDisposition::Accept,
            ),
        )
        .expect("settlement succeeds");
        for (id, rejected) in [(11, &mut first), (22, &mut second), (33, &mut third)] {
            if id != expected_id {
                assert!(matches!(
                    block_on(rejected.receive(Duration::ZERO)).expect("rejected target has no event"),
                    ReceiveOutcome::TimedOut
                ));
            }
        }
    }
    block_on(first.close()).expect("receiver closes");
    block_on(second.close()).expect("receiver closes");
    block_on(third.close()).expect("receiver closes");
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_admission_rotation_survives_full_capacity_and_membership_changes() {
    let config = LocalEventBusConfig::new()
        .max_total_outstanding(8)
        .max_total_outstanding_weight_bytes(NonZeroUsize::new(1).unwrap());
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let mut first = block_on(spi.subscribe(spi_request(11, "first", "async.local.rotate-changes")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(22, "second", "async.local.rotate-changes")))
        .expect("async subscription must be created");
    let weighted_publish = |id: u32| {
        OutboundMessage::new(
            TopicAddress::new("async.local.rotate-changes").unwrap(),
            EventId::new(format!("event-{id}")).unwrap(),
            SystemTime::UNIX_EPOCH,
            Headers::new(),
            None,
            None,
            TransportPayload::Native(Arc::new(id.to_string())),
        )
        .with_native_payload_weight_bytes(NonZeroUsize::new(1).unwrap())
    };

    let PublishAcknowledgement::DestinationAdmissions(first_admissions) =
        block_on(spi.publish(weighted_publish(1))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert!(matches!(first_admissions[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = block_on(first.receive(Duration::ZERO)).unwrap() else {
        panic!("initial target receives its event");
    };
    block_on(first.settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();

    let PublishAcknowledgement::DestinationAdmissions(second_admissions) =
        block_on(spi.publish(weighted_publish(2))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert!(matches!(second_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = block_on(second.receive(Duration::ZERO)).unwrap() else {
        panic!("successor target receives its event");
    };

    let PublishAcknowledgement::DestinationAdmissions(full_admissions) =
        block_on(spi.publish(weighted_publish(3))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert!(
        full_admissions
            .iter()
            .all(|admission| matches!(admission.status(), AdmissionStatus::Rejected(_)))
    );
    block_on(second.settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();
    let PublishAcknowledgement::DestinationAdmissions(after_full_admissions) =
        block_on(spi.publish(weighted_publish(4))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert!(matches!(after_full_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = block_on(second.receive(Duration::ZERO)).unwrap() else {
        panic!("rotated target receives after a rejected round");
    };
    block_on(second.settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();

    block_on(second.close()).unwrap();
    let mut inserted = block_on(spi.subscribe(spi_request(33, "inserted", "async.local.rotate-changes")))
        .expect("async subscription must be created");
    let PublishAcknowledgement::DestinationAdmissions(inserted_admissions) =
        block_on(spi.publish(weighted_publish(5))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert!(matches!(inserted_admissions[1].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = block_on(inserted.receive(Duration::ZERO)).unwrap() else {
        panic!("new successor target receives its event");
    };
    block_on(inserted.settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();

    block_on(first.close()).unwrap();
    block_on(inserted.close()).unwrap();
    let mut recreated_first = block_on(spi.subscribe(spi_request(7, "recreated-first", "async.local.rotate-changes")))
        .expect("async subscription must be created");
    let mut recreated_second =
        block_on(spi.subscribe(spi_request(9, "recreated-second", "async.local.rotate-changes")))
            .expect("async subscription must be created");
    let PublishAcknowledgement::DestinationAdmissions(recreated_admissions) =
        block_on(spi.publish(weighted_publish(6))).unwrap()
    else {
        panic!("local provider reports per-subscription admissions");
    };
    assert_eq!(7, recreated_admissions[0].subscription_id().value());
    assert!(matches!(recreated_admissions[0].status(), AdmissionStatus::Accepted));
    let ReceiveOutcome::Message(mut message) = block_on(recreated_first.receive(Duration::ZERO)).unwrap() else {
        panic!("rebuilt topic starts from its minimum ID");
    };
    block_on(recreated_first.settle(&message.take_settlement().unwrap(), DeliveryDisposition::Accept)).unwrap();
    block_on(recreated_first.close()).unwrap();
    block_on(recreated_second.close()).unwrap();
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).unwrap();
}

#[test]
fn test_async_local_broadcasts_to_same_subscriber_instances_and_closes_them_independently() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let topic = Topic::<String>::new("async.local.same-subscriber").expect("static test topic must be valid");
    let mut first = block_on(spi.subscribe(spi_request(50, "same-subscriber", "async.local.same-subscriber")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(51, "same-subscriber", "async.local.same-subscriber")))
        .expect("async subscription must be created");

    let first_receipt =
        block_on(bus.publish(
            PublishRequest::new(topic.clone(), "first".to_owned()).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted");
    let PublishAcknowledgement::DestinationAdmissions(first_admissions) = first_receipt.acknowledgement() else {
        panic!("local provider reports each subscription admission");
    };
    assert_eq!(2, first_admissions.len());
    assert_ne!(
        first_admissions[0].subscription_id(),
        first_admissions[1].subscription_id()
    );
    for admission in first_admissions {
        assert!(matches!(admission.status(), AdmissionStatus::Accepted));
    }
    let ReceiveOutcome::Message(first_message) =
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("first subscription receives the broadcast event");
    };
    let ReceiveOutcome::Message(second_message) =
        block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("second subscription receives the broadcast event");
    };
    let TransportPayload::Native(first_payload) = first_message.payload() else {
        panic!("local provider returns native payloads");
    };
    assert_eq!(
        "first",
        first_payload
            .downcast_ref::<String>()
            .expect("native payload must contain a String")
    );
    let TransportPayload::Native(second_payload) = second_message.payload() else {
        panic!("local provider returns native payloads");
    };
    assert_eq!(
        "first",
        second_payload
            .downcast_ref::<String>()
            .expect("native payload must contain a String")
    );
    block_on(first.close()).expect("local receiver close must complete");

    let remaining = block_on(
        bus.publish(PublishRequest::new(topic, "remaining".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    let PublishAcknowledgement::DestinationAdmissions(remaining_admissions) = remaining.acknowledgement() else {
        panic!("local provider reports each remaining subscription admission");
    };
    assert_eq!(1, remaining_admissions.len());
    assert_eq!(Id::new(51), remaining_admissions[0].subscription_id());
    assert!(matches!(
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::Closed
    ));
    let ReceiveOutcome::Message(remaining_message) =
        block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("remaining subscription receives the next event");
    };
    let TransportPayload::Native(payload) = remaining_message.payload() else {
        panic!("local provider returns native payloads");
    };
    assert_eq!(
        "remaining",
        payload
            .downcast_ref::<String>()
            .expect("native payload must contain a String")
    );
    block_on(second.close()).expect("local receiver close must complete");
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_repeated_close_of_old_subscription_preserves_reused_id() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let topic = Topic::<String>::new("async.local.reused-id").expect("static test topic must be valid");
    let mut old = block_on(spi.subscribe(spi_request(70, "reused", "async.local.reused-id")))
        .expect("async subscription must be created");
    block_on(old.close()).expect("local receiver close must complete");

    let mut replacement = block_on(spi.subscribe(spi_request(70, "replacement", "async.local.reused-id")))
        .expect("async subscription must be created");
    block_on(old.close()).expect("local receiver close must complete");
    let receipt = block_on(bus.publish(
        PublishRequest::new(topic, "still-registered".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    assert!(matches!(receipt.admission_outcome(), AdmissionOutcome::Accepted(_)));
    assert!(matches!(
        block_on(replacement.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::Message(_)
    ));

    block_on(replacement.close()).expect("local receiver close must complete");
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_same_subscriber_instances_report_independent_queue_capacity() {
    let config = LocalEventBusConfig::new().queue_capacity(1);
    let spi = Arc::new(AsyncLocalEventBusSpi::new(&config).expect("local SPI must accept its configuration"));
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let topic = Topic::<String>::new("async.local.same-subscriber-capacity").expect("static test topic must be valid");
    let mut first = block_on(spi.subscribe(spi_request(71, "same", "async.local.same-subscriber-capacity")))
        .expect("async subscription must be created");
    let mut second = block_on(spi.subscribe(spi_request(72, "same", "async.local.same-subscriber-capacity")))
        .expect("async subscription must be created");

    let _ =
        block_on(bus.publish(
            PublishRequest::new(topic.clone(), "occupy".to_owned()).expect("test publish request must be valid"),
        ))
        .expect("publish request must be admitted");
    let ReceiveOutcome::Message(mut first_occupy) =
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("first mailbox receives the first event");
    };
    block_on(
        first.settle(
            &first_occupy
                .take_settlement()
                .expect("message must carry its expected settlement token"),
            DeliveryDisposition::Accept,
        ),
    )
    .expect("local settlement operation must succeed");

    let second_receipt = block_on(
        bus.publish(PublishRequest::new(topic, "independent".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    let PublishAcknowledgement::DestinationAdmissions(admissions) = second_receipt.acknowledgement() else {
        panic!("local provider reports each subscription admission");
    };
    let first_admission = admissions
        .iter()
        .find(|item| item.subscription_id() == Id::new(71))
        .expect("admission for the expected subscription must be present");
    let second_admission = admissions
        .iter()
        .find(|item| item.subscription_id() == Id::new(72))
        .expect("admission for the expected subscription must be present");
    assert!(matches!(first_admission.status(), AdmissionStatus::Accepted));
    assert!(matches!(second_admission.status(), AdmissionStatus::Rejected(_)));

    let ReceiveOutcome::Message(mut first_independent) =
        block_on(first.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("first mailbox accepted its second event");
    };
    block_on(
        first.settle(
            &first_independent
                .take_settlement()
                .expect("message must carry its expected settlement token"),
            DeliveryDisposition::Accept,
        ),
    )
    .expect("local settlement operation must succeed");
    let ReceiveOutcome::Message(mut second_occupy) =
        block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("second mailbox retained its original event");
    };
    block_on(
        second.settle(
            &second_occupy
                .take_settlement()
                .expect("message must carry its expected settlement token"),
            DeliveryDisposition::Accept,
        ),
    )
    .expect("local settlement operation must succeed");
    block_on(first.close()).expect("local receiver close must complete");
    block_on(second.close()).expect("local receiver close must complete");
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_drop_discards_pending_messages_for_the_same_subscriber() {
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::new()))
        .expect("local event bus must be created from valid configuration");
    let topic = Topic::<String>::new("async.local.recovery").expect("static test topic must be valid");
    let first = block_on(bus.subscribe(
        SubscribeRequest::new("recoverable", topic.clone()).expect("test subscription request must be valid"),
    ))
    .expect("async subscription must be created");
    let _ = block_on(bus.publish(
        PublishRequest::new(topic.clone(), "retained".to_owned()).expect("test publish request must be valid"),
    ))
    .expect("publish request must be admitted");
    drop(first);

    drop(
        block_on(bus.subscribe(
            SubscribeRequest::new("recoverable", topic.clone()).expect("test subscription request must be valid"),
        ))
        .expect("async subscription must be created"),
    );
    let resumed = block_on(bus.subscribe(
        SubscribeRequest::new("recoverable", topic.clone()).expect("test subscription request must be valid"),
    ))
    .expect("async subscription must be created");
    let (sender, receiver) = mpsc::channel();
    let runner = thread::spawn(move || {
        block_on(resumed.run(move |delivery| {
            let _ = sender.send(delivery.payload().clone());
            async { Ok(()) }
        }))
    });
    let _ = block_on(
        bus.publish(PublishRequest::new(topic, "fresh".to_owned()).expect("test publish request must be valid")),
    )
    .expect("publish request must be admitted");
    assert_eq!(
        "fresh",
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("expected test message must arrive before timeout")
    );
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
    runner
        .join()
        .expect("subscription runner thread must not panic")
        .expect("subscription run must finish without an error");
}

#[test]
#[cfg(target_os = "linux")]
fn test_async_local_subscription_count_does_not_create_receiver_threads() {
    let name = "test_async_local_subscription_count_does_not_create_receiver_threads";
    if env::var("QUBIT_EVENT_BUS_ISOLATED_CASE").as_deref() != Ok("thread-count") {
        crate::support::isolated_process::run_case(name, "thread-count");
        return;
    }
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::new()))
        .expect("local event bus must be created from valid configuration");
    let before = fs::read_dir("/proc/self/task")
        .expect("Linux task directory must be readable")
        .count();
    let topic = Topic::<u32>::new("async.local.scale").expect("static test topic must be valid");
    let subscriptions = block_on(async {
        let mut subscriptions = Vec::new();
        for index in 0..128 {
            subscriptions.push(
                bus.subscribe(
                    SubscribeRequest::new(&format!("consumer-{index}"), topic.clone())
                        .expect("test subscription request must be valid"),
                )
                .await
                .expect("async subscription must be created"),
            );
        }
        subscriptions
    });
    let after = fs::read_dir("/proc/self/task")
        .expect("Linux task directory must be readable")
        .count();
    assert_eq!(before, after, "subscription creation must not spawn a receiver thread");
    drop(subscriptions);
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[cfg(all(test, not(target_os = "linux")))]
#[test]
#[ignore = "receiver thread-count probe requires Linux /proc/self/task"]
fn test_async_local_subscription_count_does_not_create_receiver_threads() {}

#[test]
fn test_async_local_receive_cancellation_keeps_the_message_available() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut receiver = block_on(spi.subscribe(spi_request(1, "cancel-safe", "async.local.cancel")))
        .expect("async subscription must be created");
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::TimedOut
    ));
    assert!(matches!(
        block_on(receiver.receive(Duration::from_millis(5))).expect("local receiver must return an outcome"),
        ReceiveOutcome::TimedOut
    ));
    let mut pending = Box::pin(receiver.receive(Duration::MAX));
    assert!(poll_once(pending.as_mut()).is_pending());
    drop(pending);

    let _ = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<String>::new("async.local.cancel").expect("static test topic must be valid"),
                "survives".to_owned(),
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    let outcome = block_on(receiver.receive(Duration::ZERO)).expect("local receiver must return an outcome");
    assert!(matches!(outcome, ReceiveOutcome::Message(_)));
}

#[test]
fn test_async_local_receiver_close_wakes_pending_receive() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let mut receiver = block_on(spi.subscribe(spi_request(30, "close-waiter", "async.local.close")))
        .expect("async subscription must be created");
    assert!(matches!(block_on(receiver.close()), Ok(())));
    assert!(matches!(
        block_on(receiver.receive(Duration::MAX)).expect("local receiver must return an outcome"),
        ReceiveOutcome::Closed
    ));
}

#[test]
fn test_async_local_close_removes_the_destination_and_topic_type_binding() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut receiver = block_on(spi.subscribe(spi_request(40, "close-removes", "async.local.close-removes")))
        .expect("async subscription must be created");
    block_on(receiver.close()).expect("local receiver close must complete");

    let no_destination = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<u32>::new("async.local.close-removes").expect("static test topic must be valid"),
                1,
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    assert!(matches!(
        no_destination.acknowledgement(),
        PublishAcknowledgement::DestinationAdmissions(admissions) if admissions.is_empty()
    ));

    let new_type = spi_request_with_type(41, "new-type", "async.local.close-removes", TypeId::of::<String>());
    let mut replacement = block_on(spi.subscribe(new_type)).expect("async subscription must be created");
    assert!(matches!(
        block_on(replacement.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::TimedOut
    ));
    block_on(replacement.close()).expect("local receiver close must complete");
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_drop_does_not_leave_stale_destinations() {
    let bus = block_on(AsyncEventBus::local(LocalEventBusConfig::new()))
        .expect("local event bus must be created from valid configuration");
    let topic = Topic::<u32>::new("async.local.stale-destinations").expect("static test topic must be valid");
    for index in 0..100 {
        let subscriber = format!("consumer-{index}");
        let subscription = block_on(bus.subscribe(
            SubscribeRequest::new(&subscriber, topic.clone()).expect("test subscription request must be valid"),
        ))
        .expect("async subscription must be created");
        drop(subscription);
    }

    let receipt = block_on(bus.publish(PublishRequest::new(topic, 1).expect("test publish request must be valid")))
        .expect("publish request must be admitted");
    assert!(matches!(
        receipt.acknowledgement(),
        PublishAcknowledgement::DestinationAdmissions(admissions) if admissions.is_empty()
    ));
    let _ = block_on(bus.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_drop_discards_an_unsettled_in_flight_delivery() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut first = block_on(spi.subscribe(spi_request(10, "in-flight-recovery", "async.local.requeue")))
        .expect("async subscription must be created");
    let _ = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<String>::new("async.local.requeue").expect("static test topic must be valid"),
                "redeliver".to_owned(),
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    let ReceiveOutcome::Message(mut first_message) =
        block_on(first.receive(Duration::MAX)).expect("local receiver must return an outcome")
    else {
        panic!("message should be delivered");
    };
    assert!(first_message.take_settlement().is_some());
    drop(first);

    let mut second = block_on(spi.subscribe(spi_request(11, "in-flight-recovery", "async.local.requeue")))
        .expect("async subscription must be created");
    assert!(matches!(
        block_on(second.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::TimedOut
    ));
    block_on(second.close()).expect("local receiver close must complete");
}

#[test]
fn test_async_local_settle_and_close_can_be_retried_after_unpolled_future_drop() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let mut receiver = block_on(spi.subscribe(spi_request(35, "cancelled-ops", "async.local.cancelled-ops")))
        .expect("async subscription must be created");
    let _ = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<String>::new("async.local.cancelled-ops").expect("static test topic must be valid"),
                "settle after retry".to_owned(),
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    let ReceiveOutcome::Message(mut message) =
        block_on(receiver.receive(Duration::ZERO)).expect("local receiver must return an outcome")
    else {
        panic!("message should be delivered");
    };
    let token = message
        .take_settlement()
        .expect("local delivery has a settlement token");

    drop(receiver.settle(&token, DeliveryDisposition::Accept));
    block_on(receiver.settle(&token, DeliveryDisposition::Accept)).expect("local settlement operation must succeed");
    drop(receiver.close());
    block_on(receiver.close()).expect("local receiver close must complete");
    assert!(matches!(
        block_on(receiver.receive(Duration::ZERO)).expect("local receiver must return an outcome"),
        ReceiveOutcome::Closed
    ));
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
}

#[test]
fn test_async_local_shutdown_wakes_pending_receives_and_cancelled_shutdown_can_retry() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let mut receiver = block_on(spi.subscribe(spi_request(20, "shutdown-waiter", "async.local.cancel")))
        .expect("async subscription must be created");
    let mut receive = Box::pin(receiver.receive(Duration::MAX));
    assert!(poll_once(receive.as_mut()).is_pending());
    let _ = block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete");
    assert!(matches!(
        poll_once(receive.as_mut()),
        Poll::Ready(Ok(ReceiveOutcome::Closed))
    ));
    drop(receive);

    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let _receiver = block_on(spi.subscribe(spi_request(21, "graceful-waiter", "async.local.cancel")))
        .expect("async subscription must be created");
    let _ = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<String>::new("async.local.cancel").expect("static test topic must be valid"),
                "pending".to_owned(),
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    let mut graceful = Box::pin(spi.shutdown(ShutdownMode::Graceful { timeout: Duration::MAX }));
    assert!(poll_once(graceful.as_mut()).is_pending());
    drop(graceful);
    assert!(matches!(
        block_on(spi.shutdown(ShutdownMode::Immediate)).expect("local event bus shutdown must complete"),
        ShutdownOutcome::Complete
    ));
}

#[test]
fn test_async_local_graceful_shutdown_observes_finite_timeout() {
    let spi = Arc::new(
        AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new()).expect("local SPI must accept its configuration"),
    );
    let bus = AsyncEventBus::from_spi(
        ProviderId::new("local").expect("static local provider ID must be valid"),
        spi.clone(),
    )
    .expect("valid provider capabilities");
    let _receiver = block_on(spi.subscribe(spi_request(34, "finite-shutdown", "async.local.finite")))
        .expect("async subscription must be created");
    let _ = block_on(
        bus.publish(
            PublishRequest::new(
                Topic::<String>::new("async.local.finite").expect("static test topic must be valid"),
                "pending".to_owned(),
            )
            .expect("test publish request must be valid"),
        ),
    )
    .expect("publish request must be admitted");
    assert!(matches!(
        block_on(spi.shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_millis(1),
        }))
        .expect("local event bus shutdown must complete"),
        ShutdownOutcome::TimedOut
    ));
}

/// Builds a local SPI request for a native `String` payload.
fn spi_request(id: u64, subscriber: &str, topic: &str) -> SpiSubscriptionRequest {
    spi_request_with_type(id, subscriber, topic, TypeId::of::<String>())
}

/// Builds a local SPI request with an explicit native payload type identity.
fn spi_request_with_type(id: u64, subscriber: &str, topic: &str, payload_type_id: TypeId) -> SpiSubscriptionRequest {
    SpiSubscriptionRequest::new(
        Id::new(id),
        TopicAddress::new(topic).expect("static SPI topic address must be valid"),
        SubscriberId::new(subscriber).expect("static subscriber ID must be valid"),
        None,
        SubscriptionDurability::Ephemeral,
        StartPosition::New,
        ProviderOptions::default(),
        payload_type_id,
    )
}

#[cfg(feature = "conformance")]
#[test]
fn test_async_local_passes_public_spi_conformance_publish_cases() {
    let report = block_on(run_async(
        || async {
            Arc::new(
                AsyncLocalEventBusSpi::new(&LocalEventBusConfig::new())
                    .expect("local SPI must accept its configuration"),
            ) as Arc<dyn AsyncEventBusSpi>
        },
        &AsyncConformanceHooks::default(),
    ));
    assert!(report.all_passed());
    report.assert_all_passed();
}
