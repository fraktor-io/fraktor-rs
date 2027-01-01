// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks ownership, re-entry, and error coverage for identified breakers.

use core::any::type_name;
use core::error::Error;
use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::extension::{ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::{CircuitBreakerConfig, CircuitBreakersConfig},
  error::{CircuitBreakerError, CircuitBreakerFailureError, CircuitBreakerSettingsError},
  registry::CircuitBreakersRegistryId,
  CircuitBreaker, WeakCircuitBreaker,
};

use super::circuit_breaker_registry_system::System;
use crate::Allowed;

#[test]
fn extension_owns_the_breaker_and_weak_listener_can_reenter() {
  let mut system = System::new("CircuitBreakerLifetime", CircuitBreakersConfig::default());
  let breaker = CircuitBreaker::lookup("one", &mut system.system).unwrap();
  let extension = CircuitBreakersRegistryId.get(&mut system.system).unwrap();
  let same_extension = CircuitBreakersRegistryId.get(&mut system.system).unwrap();
  assert!(Arc::ptr_eq(&extension, &same_extension));
  drop((extension, same_extension));

  let weak = breaker.downgrade();
  let listener = breaker.downgrade();
  let reentered = Arc::new(AtomicBool::new(false));
  let checked = reentered.clone();
  breaker.on_call_success(move |_| {
    listener.upgrade().unwrap().fail().unwrap();
    checked.store(true, Ordering::Release);
  });
  assert_eq!(breaker.call_with_sync_circuit_breaker(|| Ok::<_, Allowed>(42)).unwrap(), 42);
  assert!(reentered.load(Ordering::Acquire));
  drop(breaker);
  assert!(weak.upgrade().is_some());
  drop(system);
  assert!(weak.upgrade().is_none());
}

struct ReenterOnDrop(WeakCircuitBreaker);

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    if let Some(breaker) = self.0.upgrade() {
      breaker.fail().unwrap();
    }
  }
}

#[test]
fn registry_teardown_allows_a_listener_drop_to_reenter_a_breaker() {
  let mut system = System::new("CircuitBreakerDropReentry", CircuitBreakersConfig::default());
  let companion = CircuitBreaker::lookup("companion", &mut system.system).unwrap();
  let breaker = CircuitBreaker::lookup("with-listener", &mut system.system).unwrap();
  let listener = ReenterOnDrop(companion.downgrade());
  breaker.on_call_success(move |_| assert!(listener.0.upgrade().is_some()));

  drop(breaker);
  assert_eq!(companion.current_failure_count(), 0);
  drop(system);
  assert_eq!(companion.current_failure_count(), 1);
}

#[test]
fn explicit_empty_allowlist_and_builder_copies_use_effective_settings() {
  let config = CircuitBreakersConfig::default()
    .with_section(
      "default",
      CircuitBreakerConfig {
        max_failures: Some(1),
        exception_allowlist: Some([type_name::<Allowed>().into()].into()),
        ..CircuitBreakerConfig::default()
      },
    )
    .with_section(
      "strict",
      CircuitBreakerConfig { exception_allowlist: Some(Default::default()), ..CircuitBreakerConfig::default() },
    );
  let mut system = System::new("CircuitBreakerDefaults", config);
  let default = CircuitBreaker::lookup("default", &mut system.system).unwrap();
  let strict = CircuitBreaker::lookup("strict", &mut system.system).unwrap();
  let copy = default.with_random_factor(0.0).unwrap().with_exponential_backoff(Duration::from_secs(60));

  for breaker in [&default, &copy, &strict] {
    assert!(matches!(
      breaker.call_with_sync_circuit_breaker(|| Err::<(), _>(Allowed)),
      Err(CircuitBreakerError::Failed(Allowed))
    ));
  }
  assert!(default.is_closed());
  assert!(copy.is_closed());
  assert!(strict.is_open());
}

#[test]
fn completion_exposes_its_concrete_cause() {
  let completion = CircuitBreakerFailureError::completion(Some(CircuitBreakerFailureError::new(Allowed)));
  assert!(completion.source().unwrap().is::<Allowed>());
  let nested = CircuitBreakerFailureError::completion(Some(completion));
  assert!(nested.source().unwrap().is::<CircuitBreakerFailureError>());
  assert!(CircuitBreakerFailureError::completion(None).source().is_none());
}

#[test]
fn a_section_with_an_invalid_factor_is_refused_on_every_lookup() {
  let invalid = [
    (Some(0.5), None, CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall(0.5)),
    (None, Some(1.5), CircuitBreakerSettingsError::RandomFactorOutOfRange(1.5)),
  ];
  for (exponential_backoff, random_factor, expected) in invalid {
    let config = CircuitBreakersConfig::default().with_section(
      "invalid",
      CircuitBreakerConfig { exponential_backoff, random_factor, ..CircuitBreakerConfig::default() },
    );
    let mut system = System::new("CircuitBreakerInvalid", config);
    for _ in 0..2 {
      let error = CircuitBreaker::lookup("invalid", &mut system.system).err();
      assert_eq!(error, Some(ExtensionError::new("CircuitBreakerSettingsError", expected.to_string())));
    }
    assert!(CircuitBreaker::lookup("valid", &mut system.system).is_ok());
  }
}
