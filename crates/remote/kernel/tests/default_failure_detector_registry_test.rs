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

//! `DefaultFailureDetectorRegistry` under real threads, and calls back into it. Each thread that has to
//! overlap another one waits for it on a channel, so no test depends on timing.

extern crate fraktor_remote_testkit;

mod support {
  mod serializing_system;
  mod test_time;
  mod warnings;

  pub(super) use serializing_system::start_system;
  pub(super) use test_time::TestTime;
  pub(super) use warnings::Warnings;
}

use std::{
  collections::VecDeque,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{sync_channel, Receiver, SyncSender},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  DefaultFailureDetectorRegistry, FailureDetector,
};
use fraktor_remote_port::RemoteClockPort;
use support::{start_system, TestTime, Warnings};

const THREADS: usize = 8;
const HEARTBEATS: usize = 500;

type Hook = Box<dyn FnOnce() + Send>;
/// What the next heartbeats run, one each, before they count.
type Hooks = Arc<Mutex<VecDeque<Hook>>>;

/// Counts its heartbeats.
#[derive(Clone, Default)]
struct Counter {
  heartbeats: usize,
  address: String,
  hooks: Hooks,
}

impl FailureDetector for Counter {
  fn is_available(&self) -> bool {
    self.heartbeats < 3
  }

  fn is_monitoring(&self) -> bool {
    self.heartbeats > 0
  }

  fn heartbeat(&mut self) {
    let hook = self.hooks.lock().expect("hooks").pop_front();
    if let Some(hook) = hook {
      hook();
    }
    self.heartbeats += 1;
  }

  fn set_address(&mut self, address: &str) {
    self.address = address.to_owned();
  }
}

type Factory = Box<dyn Fn() -> Counter + Send + Sync>;
type Registry = DefaultFailureDetectorRegistry<usize, Factory, Counter>;

fn registry(factory: impl Fn() -> Counter + Send + Sync + 'static) -> Arc<Registry> {
  Arc::new(DefaultFailureDetectorRegistry::new(Box::new(factory), |resource| format!("node-{resource}")))
}

fn heartbeats(registry: &Registry, resource: usize) -> usize {
  registry.detector(&resource).map_or(0, |detector| detector.heartbeats)
}

/// A hook that reports that it runs, and goes on when it is told to.
fn pause() -> (Hook, Receiver<()>, SyncSender<()>) {
  let ((reached, is_reached), (go, goes)) = (sync_channel(1), sync_channel(1));
  let hook = Box::new(move || {
    reached.send(()).expect("the test waits");
    wait(&goes);
  });
  (hook, is_reached, go)
}

fn wait(signal: &Receiver<()>) {
  signal.recv_timeout(TestTime::dilated(Duration::from_secs(10))).expect("the other thread goes on");
}

#[test]
fn no_heartbeat_of_a_shared_resource_is_lost() {
  let registry = registry(Counter::default);
  thread::scope(|scope| {
    for thread in 0..THREADS {
      let registry = &registry;
      scope.spawn(move || {
        for _ in 0..HEARTBEATS {
          registry.heartbeat(0);
          registry.heartbeat(1 + thread);
        }
      });
    }
  });
  assert_eq!(heartbeats(&registry, 0), THREADS * HEARTBEATS);
  for thread in 0..THREADS {
    assert_eq!(heartbeats(&registry, 1 + thread), HEARTBEATS, "the resource of thread {thread}");
  }
}

/// A clock that stands still.
#[derive(Clone)]
struct StoppedClock;

impl RemoteClockPort for StoppedClock {
  fn now_nanos(&self) -> u64 {
    0
  }
}

/// The detector of Pekko with its event stream. Without a pause each interval in the history is warned of, and
/// a heartbeat that was overtaken warns again.
#[test]
fn threads_share_a_phi_accrual_detector_that_warns() {
  const EACH: usize = 100;
  let mut system = start_system();
  let warnings = Warnings::of(&mut system);
  let events = system.event_stream();
  let registry = DefaultFailureDetectorRegistry::new(
    move || {
      let detector = PhiAccrualFailureDetector::new(PhiAccrualSettings::default(), StoppedClock);
      detector.expect("valid settings").with_event_stream(events.clone())
    },
    |resource: &usize| format!("node-{resource}"),
  );
  thread::scope(|scope| {
    for _ in 0..THREADS {
      scope.spawn(|| (0..EACH).for_each(|_| registry.heartbeat(0)));
    }
  });
  let recorded = THREADS * EACH - 1;
  let detector = registry.detector(&0).expect("a detector");
  // The two estimates come first.
  assert_eq!(detector.history().intervals().len(), 2 + recorded);
  let warned = warnings.take_named();
  assert!(warned.len() >= recorded, "{} warnings for {recorded} intervals", warned.len());
  assert!(warned.iter().all(|warning| *warning == ("node-0".to_owned(), 0)));
}

#[test]
fn a_removal_or_a_reset_does_not_touch_other_calls() {
  let registry = registry(Counter::default);
  thread::scope(|scope| {
    for thread in 0..THREADS {
      let registry = &registry;
      scope.spawn(move || {
        for _ in 0..HEARTBEATS {
          registry.heartbeat(thread);
          assert!(registry.is_monitoring(&thread) && registry.is_available(&thread));
          registry.remove(&thread);
          assert!(!registry.is_monitoring(&thread) && registry.is_available(&thread));
        }
        registry.heartbeat(thread);
      });
    }
  });
  assert!((0..THREADS).all(|thread| heartbeats(&registry, thread) == 1));
  registry.reset();
  assert!((0..THREADS).all(|thread| registry.detector(&thread).is_none()));
}

/// The slower thread has a detector of its own when the other one registers. The registered one gets both
/// heartbeats.
#[test]
fn overlapping_first_heartbeats_share_the_detector_that_is_registered_first() {
  let (hooks, created) = (Hooks::default(), Arc::new(AtomicUsize::new(0)));
  let (hook, reached, go) = pause();
  hooks.lock().expect("hooks").push_back(hook);
  let (factory_hooks, count) = (hooks, created.clone());
  let registry = registry(move || {
    count.fetch_add(1, Ordering::SeqCst);
    Counter { hooks: factory_hooks.clone(), ..Counter::default() }
  });
  thread::scope(|scope| {
    scope.spawn(|| registry.heartbeat(7));
    wait(&reached);
    registry.heartbeat(7);
    assert_eq!(heartbeats(&registry, 7), 1);
    go.send(()).expect("the slower thread waits");
  });
  assert_eq!(heartbeats(&registry, 7), 2);
  assert_eq!(created.load(Ordering::SeqCst), 2);
  assert_eq!(registry.detector(&7).expect("a detector").address, "node-7");
}

/// A heartbeat that another one overtook counts from the state that the other one left.
#[test]
fn a_heartbeat_that_was_overtaken_starts_again() {
  let hooks = Hooks::default();
  let factory_hooks = hooks.clone();
  let registry = registry(move || Counter { hooks: factory_hooks.clone(), ..Counter::default() });
  registry.heartbeat(0);
  let (hook, reached, go) = pause();
  hooks.lock().expect("hooks").push_back(hook);
  thread::scope(|scope| {
    scope.spawn(|| registry.heartbeat(0));
    wait(&reached);
    registry.heartbeat(0);
    assert_eq!(heartbeats(&registry, 0), 2);
    go.send(()).expect("the slower thread waits");
  });
  assert_eq!(heartbeats(&registry, 0), 3);
}

/// Neither the factory nor a detector runs under a lock, so both may use the registry.
#[test]
fn the_factory_and_a_detector_may_call_the_registry() {
  let own: Arc<Mutex<Weak<Registry>>> = Arc::new(Mutex::new(Weak::new()));
  let (hooks, factory_own) = (Hooks::default(), own.clone());
  let factory_hooks = hooks.clone();
  let registry = registry(move || {
    let registry = factory_own.lock().expect("the registry").upgrade();
    assert!(registry.is_some_and(|registry| !registry.is_monitoring(&0)));
    Counter { hooks: factory_hooks.clone(), ..Counter::default() }
  });
  *own.lock().expect("the registry") = Arc::downgrade(&registry);
  let nested = Arc::downgrade(&registry);
  hooks.lock().expect("hooks").push_back(Box::new(move || {
    let registry = nested.upgrade().expect("the registry");
    registry.remove(&0);
    registry.reset();
  }));
  registry.heartbeat(0);
  assert_eq!(heartbeats(&registry, 0), 1);
}

/// Dropping a detector may call the registry as well, and the registry keeps none that it no longer has.
#[test]
fn a_removed_detector_is_dropped_outside_the_lock() {
  struct OnDrop(Weak<DropRegistry>, Arc<AtomicUsize>);
  impl Drop for OnDrop {
    fn drop(&mut self) {
      if let Some(registry) = self.0.upgrade() {
        assert!(!registry.is_monitoring(&0));
        self.1.fetch_add(1, Ordering::SeqCst);
      }
    }
  }
  #[derive(Clone)]
  struct Dropping(Arc<Mutex<Option<OnDrop>>>);
  impl FailureDetector for Dropping {
    fn is_available(&self) -> bool {
      true
    }
    fn is_monitoring(&self) -> bool {
      true
    }
    fn heartbeat(&mut self) {}
  }
  type DropRegistry = DefaultFailureDetectorRegistry<usize, Box<dyn Fn() -> Dropping + Send + Sync>, Dropping>;

  let registry: Arc<DropRegistry> =
    Arc::new(DefaultFailureDetectorRegistry::new(Box::new(|| Dropping(Arc::new(Mutex::new(None)))), |resource| {
      resource.to_string()
    }));
  let dropped = Arc::new(AtomicUsize::new(0));
  let arm = || {
    registry.heartbeat(0);
    let slot = registry.detector(&0).expect("a detector").0.clone();
    let empty = slot.lock().expect("slot").replace(OnDrop(Arc::downgrade(&registry), dropped.clone()));
    assert!(empty.is_none());
  };
  arm();
  registry.remove(&0);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
  arm();
  registry.reset();
  assert_eq!(dropped.load(Ordering::SeqCst), 2);
}
