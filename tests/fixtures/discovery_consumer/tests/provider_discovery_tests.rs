// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

//! Verifies that an independently compiled provider is discoverable by a
//! consumer.

use discovery_provider_fixture as _;
use qubit_event_bus::EventBusConfig;
use qubit_event_bus::EventBusRegistry;
use qubit_spi::ProviderSelection;

#[test]
fn test_discovers_and_constructs_provider_from_another_crate() {
    let registry = EventBusRegistry::discover().expect("linked provider should be discoverable");
    assert!(
        registry
            .provider_ids()
            .iter()
            .any(|id| id.as_str() == "fixture-provider")
    );
    registry
        .set_default_selection(ProviderSelection::named("fixture-provider").unwrap())
        .unwrap();
    registry.seal();
    let _bus = registry.create(&EventBusConfig::default()).unwrap();
}
