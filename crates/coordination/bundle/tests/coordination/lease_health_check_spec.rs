// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0:
//! `coordination/src/test/scala/org/apache/pekko/coordination/lease/LeaseHealthCheckSpec.scala`

use std::{
  error::Error,
  fmt, mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::DispatchSettings,
    logging::{LoggerSpec, LoggersSetup},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
  },
  dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  routing::AskTimeoutError,
};
use fraktor_actor_port::ExecutionFailure;
use fraktor_coordination::lease::{
  config::{CoordinationSetup, HeartbeatInterval, LeaseConfig},
  LeaseError, LeaseHealthCheck, LeaseSettings,
};

use crate::host::{MockLease, TestSystem};

fn mock_lease_config() -> LeaseConfig {
  LeaseConfig::new()
    .with_lease_class("MockLease")
    .with_heartbeat_timeout(Duration::from_secs(100))
    .with_heartbeat_interval(HeartbeatInterval::Every(Duration::from_secs(1)))
    .with_lease_operation_timeout(Duration::from_secs(2))
}

struct Fixture {
  system: TestSystem,
  lease: Arc<MockLease>,
  health_check: LeaseHealthCheck,
}

fn health_check_with(next_acquire: impl Fn() -> Result<bool, LeaseError> + Send + Sync + 'static) -> Fixture {
  health_check_in(TestSystem::new(CoordinationSetup::new()), next_acquire)
}

fn health_check_in(
  system: TestSystem,
  next_acquire: impl Fn() -> Result<bool, LeaseError> + Send + Sync + 'static,
) -> Fixture {
  let settings = LeaseSettings::from_config(mock_lease_config(), "test-lease", "test-owner").expect("valid settings");
  let lease = Arc::new(MockLease::new(settings));
  lease.set_next_acquire(next_acquire);
  let health_check = LeaseHealthCheck::with_lease(&system.system.downgrade(), lease.clone());
  Fixture { system, lease, health_check }
}

impl Fixture {
  fn check(&mut self) -> bool {
    self.system.wait_for(self.health_check.check()).expect("the check ends")
  }
}

// LeaseHealthCheckSpec: return true and release lease on successful acquisition
#[test]
fn returns_true_and_releases_lease_on_successful_acquisition() {
  let mut fixture = health_check_with(|| Ok(true));
  assert!(fixture.check());
  assert_eq!(fixture.lease.releases(), 1);
}

// LeaseHealthCheckSpec: not call acquire again after healthCheckPassed is true
#[test]
fn does_not_call_acquire_again_after_the_check_passed() {
  let mut fixture = health_check_with(|| Ok(true));
  assert!(fixture.check());
  assert_eq!(fixture.lease.acquires(), 1);
  assert!(fixture.check());
  assert_eq!(fixture.lease.acquires(), 1);
}

// LeaseHealthCheckSpec: return true on lease conflict
#[test]
fn returns_true_on_lease_conflict() {
  let mut fixture = health_check_with(|| Ok(false));
  assert!(fixture.check());
  assert_eq!(fixture.lease.releases(), 0, "the lease of another owner is not released");
}

// LeaseHealthCheckSpec: return false on LeaseException
#[test]
fn returns_false_on_lease_error() {
  let mut fixture = health_check_with(|| Err(LeaseError::Failed("API error".to_owned())));
  assert!(!fixture.check());
}

// LeaseHealthCheckSpec: return false on AskTimeoutException
#[test]
fn returns_false_on_ask_timeout() {
  let mut fixture = health_check_with(|| Err(LeaseError::AskTimedOut(AskTimeoutError::new("timeout"))));
  assert!(!fixture.check());
}

#[derive(Debug)]
struct GenericError;

impl fmt::Display for GenericError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("generic error")
  }
}

impl Error for GenericError {}

// LeaseHealthCheckSpec: return false on generic Exception
#[test]
fn returns_false_on_generic_error() {
  let mut fixture = health_check_with(|| Err(LeaseError::Other(Arc::new(GenericError))));
  assert!(!fixture.check());
}

// `LeaseHealthCheck.scala:78-86`: a failed check leaves the next one to ask again.
#[test]
fn a_failed_check_is_repeated() {
  let mut fixture = health_check_with(|| Err(LeaseError::Failed("API error".to_owned())));
  assert!(!fixture.check());
  fixture.lease.set_next_acquire(|| Ok(true));
  assert!(fixture.check());
  assert_eq!((fixture.lease.acquires(), fixture.lease.releases()), (2, 1));
}

// A Scala `Future` goes on when nobody waits for it.
type Task = Box<dyn FnOnce() + Send>;

/// A default dispatcher whose tasks wait until the test runs them.
#[derive(Clone, Default)]
struct HeldTasks(Arc<Mutex<Vec<Task>>>);

impl HeldTasks {
  fn run_all(&self) {
    loop {
      let tasks = mem::take(&mut *self.0.lock().expect("tasks"));
      if tasks.is_empty() {
        return;
      }
      tasks.into_iter().for_each(|task| task());
    }
  }
}

impl TaskExecutor for HeldTasks {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.0.lock().expect("tasks").push(task);
    Ok(())
  }
}

#[test]
fn an_acquire_that_has_ended_is_judged_on_the_dispatcher_and_not_on_the_caller() {
  let tasks = HeldTasks::default();
  let bootstrap = BootstrapSetup::new().with_default_execution_context(Arc::new(tasks.clone()));
  // The default logger answers from an actor, and nobody would run its task.
  let loggers = LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]);
  // The host has no threads for the internal dispatcher.
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty().with_setup(bootstrap).with_setup(loggers).with_setup(internal_is_default);
  let system = TestSystem::with_setup(setup);
  let mut fixture = health_check_in(system, || Ok(true));
  tasks.run_all();

  let first = fixture.health_check.check();
  assert_eq!((fixture.lease.acquires(), fixture.lease.releases()), (1, 0), "the caller only acquires");
  let second = fixture.health_check.check();
  assert_eq!(fixture.lease.acquires(), 2, "no check has passed before the dispatcher runs");
  tasks.run_all();
  assert_eq!(fixture.lease.releases(), 2);
  assert!(fixture.system.wait_for(first).expect("the first check ends"));
  assert!(fixture.system.wait_for(second).expect("the second check ends"));

  assert!(fixture.check(), "a check that passed needs no dispatcher");
  assert_eq!(fixture.lease.acquires(), 2);
}

#[test]
fn a_check_goes_on_when_its_future_is_dropped() {
  let mut fixture = health_check_with(|| Ok(true));
  drop(fixture.health_check.check());
  fixture.system.errors();
  assert_eq!((fixture.lease.acquires(), fixture.lease.releases()), (1, 1));
}

// `LeaseHealthCheck.scala:55-59`: a check has a lease and an owner of its own from the provider.
#[test]
fn takes_a_lease_of_its_own_from_the_provider() {
  let names = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&names);
  let setup = CoordinationSetup::new().with_lease_config("mock-lease", mock_lease_config()).with_implementation(
    "MockLease",
    move |settings, _| {
      seen.lock().expect("names").push((settings.lease_name().to_owned(), settings.owner_name().to_owned()));
      Ok(Arc::new(MockLease::new(settings)))
    },
  );
  let mut system = TestSystem::new(setup);
  for _ in 0..2 {
    let health_check = LeaseHealthCheck::new(&system.system.downgrade(), "mock-lease").expect("the check");
    assert!(system.wait_for(health_check.check()).expect("the check ends"));
  }
  let names = names.lock().expect("names");
  assert!(names.iter().all(|(lease, owner)| lease.starts_with("lease-") && owner.starts_with("owner-")), "{names:?}");
  assert_ne!(names[0], names[1]);
}
