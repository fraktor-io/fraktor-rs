// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0:
//! `coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.
//! scala`
//!
//! A test that compares classes there looks at the implementation that made the lease here.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_coordination::lease::{
  config::{CoordinationSetup, HeartbeatInterval, LeaseConfig},
  provider::{LeaseProvider, LeaseProviderError},
  Lease, LeaseError, LeaseSettings, LeaseUsageSettings,
};

use crate::host::{Resource, ResourceLease, TestSystem};

const fn seconds(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

pub(crate) fn section(lease_class: &str, heartbeat_timeout: u64) -> LeaseConfig {
  LeaseConfig::new()
    .with_lease_class(lease_class)
    .with_heartbeat_timeout(seconds(heartbeat_timeout))
    .with_heartbeat_interval(HeartbeatInterval::Every(seconds(1)))
    .with_lease_operation_timeout(seconds(2))
}

pub(crate) fn lease_of(settings: LeaseSettings) -> Arc<dyn Lease> {
  Arc::new(ResourceLease::new(settings, Resource::default()))
}

/// The configuration of `LeaseProviderSpec.scala:42-73`. `made_by_b` counts the leases of `LeaseB`.
pub(crate) fn setup(made_by_b: &Arc<AtomicUsize>) -> CoordinationSetup {
  let made_by_b = Arc::clone(made_by_b);
  CoordinationSetup::new()
    .with_implementation("LeaseA", |settings, _| Ok(lease_of(settings)))
    .with_implementation("LeaseB", move |settings, system: &WeakActorSystem| {
      assert_eq!(system.read_setup(|setup| setup.get::<CoordinationSetup>().is_some()), Some(true));
      made_by_b.fetch_add(1, Ordering::SeqCst);
      Ok(lease_of(settings))
    })
    .with_lease_config("lease-a", section("LeaseA", 100).with_property("key1", "value1"))
    .with_lease_config("lease-b", section("LeaseB", 120).with_property("key2", "value2"))
    .with_lease_config("lease-missing", LeaseConfig::new())
    .with_lease_config("lease-unknown", section("foo.wrong.ClassName", 120))
    .with_lease_config("lease-fallback-to-defaults", LeaseConfig::new().with_lease_class("LeaseA"))
}

pub(crate) fn provider(system: &TestSystem) -> Arc<LeaseProvider> {
  LeaseProvider::get(&system.system.downgrade()).expect("the provider")
}

fn start() -> (TestSystem, Arc<LeaseProvider>) {
  let system = TestSystem::new(setup(&Arc::default()));
  let provider = provider(&system);
  (system, provider)
}

// LeaseProvider: load lease implementation
#[test]
fn loads_lease_implementation() {
  let made_by_b = Arc::default();
  let system = TestSystem::new(setup(&made_by_b));
  let provider = provider(&system);

  let lease_a = provider.get_lease("a", "lease-a", "owner1").expect("lease a");
  assert_eq!(made_by_b.load(Ordering::SeqCst), 0);
  let settings = lease_a.settings();
  assert_eq!(settings.lease_name(), "a");
  assert_eq!(settings.owner_name(), "owner1");
  assert_eq!(settings.lease_config().property("key1"), Some("value1"));
  assert_eq!(settings.timeout_settings().heartbeat_timeout(), seconds(100));
  assert_eq!(settings.timeout_settings().heartbeat_interval(), seconds(1));
  assert_eq!(settings.timeout_settings().operation_timeout(), seconds(2));

  let lease_b = provider.get_lease("b", "lease-b", "owner2").expect("lease b");
  assert_eq!(made_by_b.load(Ordering::SeqCst), 1);
  let settings = lease_b.settings();
  assert_eq!(settings.lease_name(), "b");
  assert_eq!(settings.owner_name(), "owner2");
  assert_eq!(settings.lease_config().property("key2"), Some("value2"));
}

// LeaseProvider: load defaults for timeouts if not specified
#[test]
fn loads_defaults_for_timeouts_if_not_specified() {
  let (_system, provider) = start();
  let defaults = provider.get_lease("a", "lease-fallback-to-defaults", "owner1").expect("the lease");
  let timeouts = defaults.settings().timeout_settings();
  assert_eq!(timeouts.operation_timeout(), seconds(5));
  assert_eq!(timeouts.heartbeat_timeout(), seconds(120));
  assert_eq!(timeouts.heartbeat_interval(), seconds(12));
}

// LeaseProvider: return same instance for same leaseName, configPath and owner
#[test]
fn returns_same_instance_for_same_lease_name_config_path_and_owner() {
  let (_system, provider) = start();
  let lease_a1 = provider.get_lease("a2", "lease-a", "owner1").expect("the lease");
  let lease_a2 = provider.get_lease("a2", "lease-a", "owner1").expect("the lease");
  assert!(Arc::ptr_eq(&lease_a1, &lease_a2));
}

// LeaseProvider: return different instance for different leaseName
#[test]
fn returns_different_instance_for_different_lease_name() {
  let (_system, provider) = start();
  let lease_a1 = provider.get_lease("a3", "lease-a", "owner1").expect("the lease");
  let lease_a2 = provider.get_lease("a3b", "lease-a", "owner1").expect("the lease");
  assert!(!Arc::ptr_eq(&lease_a1, &lease_a2));
}

// LeaseProvider: return different instance for different ownerName
#[test]
fn returns_different_instance_for_different_owner_name() {
  let (_system, provider) = start();
  let lease_a1 = provider.get_lease("a4", "lease-a", "owner1").expect("the lease");
  let lease_a2 = provider.get_lease("a4", "lease-a", "owner2").expect("the lease");
  assert!(!Arc::ptr_eq(&lease_a1, &lease_a2));
}

// LeaseProvider: throw if missing lease-class config
#[test]
fn fails_if_missing_lease_class_config() {
  let (mut system, provider) = start();
  let error = provider.get_lease("x", "lease-missing", "owner1").err().expect("no lease class");
  assert!(matches!(error, LeaseProviderError::EmptyLeaseClass), "{error:?}");
  assert!(error.to_string().contains("lease-class must not be empty"), "{error}");
  assert_eq!(system.errors(), Vec::<String>::new());
}

// LeaseProvider: throw if unknown lease-class config
#[test]
fn fails_if_unknown_lease_class_config() {
  let (mut system, provider) = start();
  let error = provider.get_lease("x", "lease-unknown", "owner1").err().expect("an unknown lease class");
  assert!(
    matches!(&error, LeaseProviderError::UnknownLeaseClass { lease_class } if lease_class == "foo.wrong.ClassName"),
    "{error:?}"
  );
  assert_eq!(system.errors(), [error.to_string()]);
}

// Rust-specific: the failures that Pekko's `Config` throws.
#[test]
fn fails_if_the_section_is_missing_or_its_timeouts_are_not_valid() {
  let slow = section("LeaseA", 2).with_heartbeat_interval(HeartbeatInterval::Every(seconds(1)));
  let mut system = TestSystem::new(setup(&Arc::default()).with_lease_config("lease-slow", slow));
  let provider = provider(&system);
  let missing = provider.get_lease("x", "lease-nowhere", "owner1").err().expect("no section");
  assert!(
    matches!(&missing, LeaseProviderError::ConfigurationNotFound { config_path } if config_path == "lease-nowhere")
  );
  let slow = provider.get_lease("x", "lease-slow", "owner1").err().expect("a long interval");
  assert!(matches!(slow, LeaseProviderError::InvalidTimeouts(_)), "{slow:?}");
  assert_eq!(system.errors(), Vec::<String>::new());
}

// `LeaseProvider.scala:68-70`: the default section completes the others.
#[test]
fn an_application_can_change_the_default_section() {
  let default = LeaseConfig::new().with_heartbeat_timeout(seconds(60)).with_lease_class("LeaseA");
  let setup = setup(&Arc::default()).with_lease_config(CoordinationSetup::DEFAULT_CONFIG_PATH, default);
  let system = TestSystem::new(setup);
  let lease = provider(&system).get_lease("x", "lease-missing", "owner1").expect("the default lease class");
  assert_eq!(lease.settings().timeout_settings().heartbeat_timeout(), seconds(60));
  assert_eq!(lease.settings().timeout_settings().heartbeat_interval(), seconds(12));
}

// `computeIfAbsent` (`LeaseProvider.scala:65`) makes a lease once, whoever asks for it at the same
// time.
#[test]
fn callers_at_the_same_time_get_one_instance_and_other_keys_do_not_wait() {
  let (entered, has_entered) = mpsc::channel();
  let (go_on, may_go_on) = mpsc::channel::<()>();
  let may_go_on = Mutex::new(may_go_on);
  let made = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&made);
  let setup = setup(&Arc::default()).with_lease_config("lease-held", section("Held", 100)).with_implementation(
    "Held",
    move |settings, _| {
      count.fetch_add(1, Ordering::SeqCst);
      entered.send(()).expect("the test listens");
      may_go_on.lock().expect("gate").recv().expect("the test goes on");
      Ok(lease_of(settings))
    },
  );
  let system = TestSystem::new(setup);
  let provider = provider(&system);
  let leases = thread::scope(|scope| {
    let ask = || provider.get_lease("a", "lease-held", "owner1").expect("the lease");
    let first = scope.spawn(ask);
    has_entered.recv().expect("the first caller makes the lease");
    let second = scope.spawn(ask);
    provider.get_lease("b", "lease-a", "owner1").expect("another key does not wait");
    go_on.send(()).expect("the implementation waits");
    [first.join().expect("first"), second.join().expect("second")]
  });
  assert!(Arc::ptr_eq(&leases[0], &leases[1]));
  assert_eq!(made.load(Ordering::SeqCst), 1);
}

// Rust-specific: an implementation that asks for its own lease gets an error, and may ask for
// another.
#[test]
fn a_recursive_lookup_fails_and_another_key_does_not() {
  let setup = setup(&Arc::default()).with_lease_config("lease-loop", section("Loop", 100)).with_implementation(
    "Loop",
    |settings, system| {
      let provider = LeaseProvider::get(system).expect("the provider");
      provider.get_lease("b", "lease-a", "owner1").expect("another key");
      match provider.get_lease(settings.lease_name(), "lease-loop", settings.owner_name()) {
        | Ok(lease) => Ok(lease),
        | Err(error) => Err(LeaseError::Other(Arc::new(error))),
      }
    },
  );
  let mut system = TestSystem::new(setup);
  let error = provider(&system).get_lease("a", "lease-loop", "owner1").err().expect("a loop");
  let expected = LeaseProviderError::RecursiveLookup.to_string();
  assert!(matches!(&error, LeaseProviderError::CreationFailed { lease_class, .. } if lease_class == "Loop"));
  assert_eq!(error.to_string(), expected);
  assert_eq!(system.errors(), [expected]);
}

// Rust-specific: a panic of an implementation leaves the key free.
#[test]
fn a_handled_recursive_lookup_keeps_the_lease_that_is_being_made() {
  let made = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&made);
  let setup = setup(&Arc::default()).with_lease_config("lease-loop", section("Loop", 100)).with_implementation(
    "Loop",
    move |settings, system| {
      count.fetch_add(1, Ordering::SeqCst);
      let provider = LeaseProvider::get(system).expect("the provider");
      let again = provider.get_lease(settings.lease_name(), "lease-loop", settings.owner_name());
      assert!(matches!(again, Err(LeaseProviderError::RecursiveLookup)));
      Ok(lease_of(settings))
    },
  );
  let mut system = TestSystem::new(setup);
  let provider = provider(&system);
  let first = provider.get_lease("a", "lease-loop", "owner1").expect("the implementation handles the failure");
  let second = provider.get_lease("a", "lease-loop", "owner1").expect("the lease");
  assert!(Arc::ptr_eq(&first, &second), "the provider keeps the lease");
  assert_eq!(made.load(Ordering::SeqCst), 1);
  assert_eq!(system.errors(), Vec::<String>::new());
}

#[test]
fn a_lookup_after_a_panic_tries_again() {
  let calls = AtomicUsize::new(0);
  let setup = setup(&Arc::default()).with_lease_config("lease-panics", section("Panics", 100)).with_implementation(
    "Panics",
    move |settings, _| {
      assert!(calls.fetch_add(1, Ordering::SeqCst) > 0, "the first call panics");
      Ok(lease_of(settings))
    },
  );
  let system = TestSystem::new(setup);
  let provider = provider(&system);
  let ask = || provider.get_lease("a", "lease-panics", "owner1").map(|_| ());
  assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(ask)).is_err(), "the panic reaches the caller");
  ask().expect("the second call makes the lease");
}

// Rust-specific: the leases go with the system, so the provider keeps no cycle.
#[test]
fn the_leases_go_with_the_system() {
  let (system, provider) = start();
  let lease = Arc::downgrade(&provider.get_lease("a", "lease-a", "owner1").expect("the lease"));
  drop(provider);
  assert!(lease.upgrade().is_some(), "the system keeps the lease");
  drop(system);
  assert!(lease.upgrade().is_none(), "nothing keeps the lease");
}

// `LeaseUsageSettings.scala:53-55`
#[test]
fn usage_settings_show_a_custom_lease_name() {
  let usage = LeaseUsageSettings::new("lease-a", seconds(5));
  assert_eq!(usage.lease_name(), "");
  assert_eq!(usage.to_string(), "LeaseUsageSettings(lease-a, 5.000 s)");
  assert_eq!(usage.with_lease_name("mine").to_string(), "LeaseUsageSettings(lease-a, 5.000 s, mine)");
}
