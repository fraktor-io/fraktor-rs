// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `DefaultFailureDetectorRegistry` frees no detector while it holds its creation lock. The destructor of a
//! detector here waits for another thread that registers a resource, so freeing one under the lock would
//! stop both threads.

extern crate fraktor_remote_testkit;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  collections::VecDeque,
  mem,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{sync_channel, RecvTimeoutError},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_remote_kernel::kernel::failure_detector::{DefaultFailureDetectorRegistry, FailureDetector};
use support::TestTime;

type Call = Box<dyn FnOnce(&Registry) + Send>;
type Factory = Box<dyn Fn() -> Probe + Send + Sync>;
type Registry = DefaultFailureDetectorRegistry<usize, Factory, Probe>;

/// What the next detector does.
#[derive(Default)]
struct Plan {
  in_factory: Option<Call>,
  in_heartbeats: VecDeque<Call>,
  waits_in_drop: bool,
}

/// What the tests and the detectors share.
#[derive(Default)]
struct Shared {
  registry: Mutex<Weak<Registry>>,
  plans: Mutex<VecDeque<Plan>>,
  /// For each destructor that waited, whether the other thread could register its resource.
  drops: Mutex<Vec<bool>>,
  next_resource: AtomicUsize,
}

impl Shared {
  fn registry(&self) -> Option<Arc<Registry>> {
    self.registry.lock().expect("the registry").upgrade()
  }

  fn plan(&self, plan: Plan) {
    self.plans.lock().expect("the plans").push_back(plan);
  }

  fn create(shared: &Arc<Self>) -> Probe {
    let plan = shared.plans.lock().expect("the plans").pop_front().unwrap_or_default();
    if let Some(call) = plan.in_factory {
      call(&shared.registry().expect("the registry"));
    }
    Probe {
      shared: Arc::clone(shared),
      in_heartbeats: Mutex::new(plan.in_heartbeats),
      waits_in_drop: plan.waits_in_drop,
    }
  }

  fn drops(&self) -> Vec<bool> {
    mem::take(&mut *self.drops.lock().expect("the drops"))
  }
}

/// A detector whose destructor may wait for a thread that registers another resource.
struct Probe {
  shared: Arc<Shared>,
  in_heartbeats: Mutex<VecDeque<Call>>,
  waits_in_drop: bool,
}

impl FailureDetector for Probe {
  fn is_available(&self) -> bool {
    true
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&self) {
    let call = self.in_heartbeats.lock().expect("the calls").pop_front();
    if let Some(call) = call {
      call(&self.shared.registry().expect("the registry"));
    }
  }
}

impl Drop for Probe {
  fn drop(&mut self) {
    let Some(registry) = self.shared.registry().filter(|_| self.waits_in_drop) else { return };
    let resource = 100 + self.shared.next_resource.fetch_add(1, Ordering::SeqCst);
    let (done, is_done) = sync_channel(1);
    thread::spawn(move || {
      registry.heartbeat(resource);
      done.send(()).unwrap_or_default();
    });
    let registered = is_done.recv_timeout(TestTime::dilated(Duration::from_secs(5))).is_ok();
    self.shared.drops.lock().expect("the drops").push(registered);
  }
}

fn start() -> (Arc<Registry>, Arc<Shared>) {
  let shared = Arc::new(Shared::default());
  let factory_shared = Arc::clone(&shared);
  let factory: Factory = Box::new(move || Shared::create(&factory_shared));
  let registry = Arc::new(DefaultFailureDetectorRegistry::new(factory, |resource: &usize| resource.to_string()));
  *shared.registry.lock().expect("the registry") = Arc::downgrade(&registry);
  (registry, shared)
}

fn call(call: impl FnOnce(&Registry) + Send + 'static) -> Call {
  Box::new(call)
}

fn waiting() -> Plan {
  Plan { waits_in_drop: true, ..Plan::default() }
}

/// The table of the outer creation replaces the one with the nested detector
/// (`DefaultFailureDetectorRegistry.scala:52,66`).
#[test]
fn a_creation_frees_the_detector_that_it_displaces_after_its_lock() {
  let (registry, shared) = start();
  shared.plan(Plan { in_factory: Some(call(|registry| registry.heartbeat(1))), ..Plan::default() });
  shared.plan(waiting());
  registry.heartbeat(0);
  assert_eq!(shared.drops(), [true]);
  assert!(registry.is_monitoring(&0) && !registry.is_monitoring(&1));
}

/// A nested creation ends while the outer one still has the lock.
#[test]
fn a_nested_creation_leaves_what_it_displaces_to_the_outer_one() {
  let (registry, shared) = start();
  let nested = Some(call(|registry| registry.heartbeat(1)));
  shared.plan(Plan { in_factory: nested, ..Plan::default() });
  shared.plan(Plan { in_factory: Some(call(|registry| registry.heartbeat(2))), ..Plan::default() });
  shared.plan(waiting());
  registry.heartbeat(0);
  assert_eq!(shared.drops(), [true]);
}

#[test]
fn a_factory_may_remove_a_detector_that_it_registered() {
  for forget in [|registry: &Registry| registry.remove(&1), |registry: &Registry| registry.reset()] {
    let (registry, shared) = start();
    let register_and_forget = call(move |registry| {
      registry.heartbeat(1);
      forget(registry);
      assert!(!registry.is_monitoring(&1));
    });
    shared.plan(Plan { in_factory: Some(register_and_forget), ..Plan::default() });
    shared.plan(waiting());
    registry.heartbeat(0);
    assert_eq!(shared.drops(), [true]);
  }
}

/// The second caller finds the detector under the lock, and a reset during its heartbeat leaves it the last user.
#[test]
fn a_caller_that_waited_for_the_lock_frees_the_detector_after_it() {
  let (registry, shared) = start();
  let ((reached, is_reached), (go, goes)) = (sync_channel(1), sync_channel::<()>(1));
  let limit = TestTime::dilated(Duration::from_secs(10));
  let pause = call(move |_| {
    reached.send(()).expect("the test waits");
    goes.recv_timeout(limit).expect("the test goes on");
  });
  let in_heartbeats = VecDeque::from([call(|_| {}), call(|registry| registry.reset())]);
  shared.plan(Plan { in_factory: Some(pause), in_heartbeats, waits_in_drop: true });
  thread::scope(|scope| {
    scope.spawn(|| registry.heartbeat(0));
    is_reached.recv_timeout(limit).expect("the factory runs");
    let (second, second_is_done) = sync_channel(1);
    let second_registry = &registry;
    scope.spawn(move || {
      second_registry.heartbeat(0);
      second.send(()).expect("the test listens");
    });
    let early = second_is_done.recv_timeout(TestTime::dilated(Duration::from_millis(50)));
    assert_eq!(early, Err(RecvTimeoutError::Timeout), "the second heartbeat waits for the creation");
    go.send(()).expect("the factory waits");
    second_is_done.recv_timeout(limit).expect("the second heartbeat");
  });
  assert_eq!(shared.drops(), [true]);
  assert!(!registry.is_monitoring(&0));
}

/// A panic leaves the lock before it frees the table that the creation began with, and the new detector.
#[test]
fn a_creation_that_panics_frees_detectors_after_its_lock() {
  let reset_and_panic = || {
    call(|registry| {
      registry.reset();
      panic!("the creation fails");
    })
  };
  let in_factory = Plan { in_factory: Some(reset_and_panic()), ..Plan::default() };
  let in_heartbeat = Plan { in_heartbeats: VecDeque::from([reset_and_panic()]), ..waiting() };
  for (plan, freed) in [(in_factory, 1), (in_heartbeat, 2)] {
    let (registry, shared) = start();
    shared.plan(waiting());
    registry.heartbeat(0);
    shared.plan(plan);
    assert!(catch_unwind(AssertUnwindSafe(|| registry.heartbeat(1))).is_err(), "the creation panics");
    assert_eq!(shared.drops(), vec![true; freed]);
    registry.heartbeat(1);
    assert!(registry.is_monitoring(&1));
  }
}
