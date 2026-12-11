// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

//! Runs the event-bus consumer behaviors demonstrated by the lifecycle
//! examples.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::Duration;

use qubit_event_bus::AsyncEventBus;
use qubit_event_bus::EventBus;
use qubit_event_bus::NotificationOutcome;
use qubit_event_bus::NotificationPublisher;
use qubit_event_bus::TryPublishError;
use qubit_event_bus::WaitOutcome;
use qubit_event_bus::local::LocalEventBusConfig;
use qubit_event_bus::model::AdmissionRequirement;
use qubit_event_bus::model::PublishRequest;
use qubit_event_bus::model::SubscribeRequest;
use qubit_event_bus::model::Topic;
use qubit_event_bus::spi::ShutdownMode;
use qubit_event_bus::spi::ShutdownOutcome;

#[test]
fn test_sync_local_delivery_example_receives_payload_and_reports_complete_shutdown() {
    let bus = EventBus::local(LocalEventBusConfig::new()).unwrap();
    let topic = Topic::<String>::new("orders.created").unwrap();
    let (sender, receiver) = mpsc::channel();
    let _subscription = bus
        .subscribe(
            SubscribeRequest::new("audit", topic.clone()).unwrap(),
            move |delivery| {
                sender.send(delivery.payload().clone()).unwrap();
            },
        )
        .unwrap();

    let _receipt = bus
        .publish_checked(
            PublishRequest::new(topic, "order-42".to_owned()).unwrap(),
            AdmissionRequirement::ProviderOrDestinationAccepted,
        )
        .unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(3)).unwrap(), "order-42");

    let report = bus
        .shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(3),
        })
        .unwrap();
    assert_eq!(report.outcome, ShutdownOutcome::Complete);
    assert_eq!(report.known_abandoned_deliveries, 0);
    assert!(report.provider_may_have_abandoned_deliveries);
}

#[tokio::test(flavor = "current_thread")]
async fn test_async_local_delivery_example_receives_payload_and_joins_runner() {
    let bus = AsyncEventBus::local(LocalEventBusConfig::new()).await.unwrap();
    let topic = Topic::<String>::new("orders.created").unwrap();
    let subscription = bus
        .subscribe(SubscribeRequest::new("audit", topic.clone()).unwrap())
        .await
        .unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let runner = tokio::spawn(async move {
        subscription
            .run(move |delivery| {
                let sender = sender.clone();
                async move {
                    sender.send(delivery.payload().clone()).await.unwrap();
                    Ok(())
                }
            })
            .await
    });

    let _receipt = bus
        .publish(PublishRequest::new(topic, "order-42".to_owned()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), receiver.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("order-42")
    );
    let report = bus
        .shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(3),
        })
        .await
        .unwrap();
    assert_eq!(report.outcome, ShutdownOutcome::Complete);
    runner.await.unwrap().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn test_async_local_shutdown_example_delivers_waits_idle_and_completes() {
    let budget = Duration::from_secs(5);
    let bus = AsyncEventBus::local(LocalEventBusConfig::default()).await.unwrap();
    let topic = Topic::<String>::new("subscription.lifecycle").unwrap();
    let subscription = bus
        .subscribe(SubscribeRequest::new("audit", topic.clone()).unwrap())
        .await
        .unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let runner = tokio::spawn(async move {
        subscription
            .run(move |delivery| {
                let sender = sender.clone();
                async move {
                    sender.send(delivery.payload().clone()).await.unwrap();
                    Ok(())
                }
            })
            .await
    });

    let receipt = bus
        .publish_checked(
            PublishRequest::new(topic.clone(), "event-1".to_owned()).unwrap(),
            AdmissionRequirement::ProviderOrDestinationAccepted,
        )
        .await
        .unwrap();
    receipt
        .check_admission(AdmissionRequirement::ProviderOrDestinationAccepted)
        .unwrap();
    assert_eq!(
        tokio::time::timeout(budget, receiver.recv()).await.unwrap().as_deref(),
        Some("event-1")
    );
    assert!(matches!(
        tokio::time::timeout(budget, bus.wait_for_received_deliveries(&topic, Some(budget)))
            .await
            .unwrap()
            .unwrap(),
        WaitOutcome::Idle
    ));

    let report = bus.shutdown(ShutdownMode::Graceful { timeout: budget }).await.unwrap();
    assert_eq!(report.outcome, ShutdownOutcome::Complete);
    assert_eq!(report.known_abandoned_deliveries, 0);
    assert!(report.provider_may_have_abandoned_deliveries);
    runner.await.unwrap().unwrap();
}

#[test]
fn test_notification_close_example_times_out_rejects_new_work_and_drains_on_retry() {
    let bus = EventBus::local(Default::default()).unwrap();
    let topic = Topic::<String>::new("notification.lifecycle").unwrap();
    let _subscription = bus
        .subscribe(SubscribeRequest::new("observer", topic.clone()).unwrap(), |_| {})
        .unwrap();
    let (seen_sender, seen_receiver) = mpsc::channel();
    let (release_sender, release_receiver) = mpsc::channel();
    let release_receiver = Mutex::new(Some(release_receiver));
    let publisher = Arc::new(
        NotificationPublisher::new(bus.clone(), topic, NonZeroUsize::new(2).unwrap(), move |outcome| {
            let first = seen_sender.send(outcome).is_ok();
            if first {
                if let Some(release) = release_receiver.lock().unwrap().take() {
                    let _ = release.recv();
                }
            }
        })
        .unwrap(),
    );

    publisher.try_publish("first".to_owned()).unwrap();
    match seen_receiver.recv_timeout(Duration::from_secs(5)).unwrap() {
        NotificationOutcome::Published(receipt) => receipt
            .check_admission(AdmissionRequirement::ProviderOrDestinationAccepted)
            .unwrap(),
        outcome => panic!("unexpected first notification outcome: {outcome:?}"),
    }
    publisher.try_publish("second".to_owned()).unwrap();

    assert_eq!(
        publisher.close_with_timeout(Duration::ZERO).unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
    assert!(matches!(
        publisher.try_publish("late".to_owned()),
        Err(TryPublishError::Closed(payload)) if payload == "late"
    ));
    assert!(matches!(seen_receiver.try_recv(), Err(mpsc::TryRecvError::Empty)));

    release_sender.send(()).unwrap();
    publisher.close_with_timeout(Duration::from_secs(5)).unwrap();
    match seen_receiver.recv_timeout(Duration::from_secs(5)).unwrap() {
        NotificationOutcome::Published(receipt) => receipt
            .check_admission(AdmissionRequirement::ProviderOrDestinationAccepted)
            .unwrap(),
        outcome => panic!("unexpected second notification outcome: {outcome:?}"),
    }
    assert!(matches!(
        seen_receiver.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));

    let report = bus
        .shutdown(ShutdownMode::Graceful {
            timeout: Duration::from_secs(5),
        })
        .unwrap();
    assert_eq!(report.outcome, ShutdownOutcome::Complete);
}
