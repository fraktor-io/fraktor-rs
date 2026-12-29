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
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  DeadlineFailureDetector, DefaultFailureDetectorRegistry, FailureDetector,
};
use fraktor_remote_port::RemoteClockPort;
use support::{start_system, TestTime, Warnings};

const THREADS: usize = 8;
const HEARTBEATS: usize = 500;

type Hook = Box<dyn FnOnce() + Send>;
/// What the next heartbeats run, one each, before they count.
type Hooks = Arc<Mutex<VecDeque<Hook>>>;

/// Counts its heartbeats.
#[derive(Default)]
struct Counter {
  heartbeats: Arc<AtomicUsize>,
  address: String,
  hooks: Hooks,
}

impl FailureDetector for Counter {
  fn is_available(&self) -> bool {
    self.heartbeats.load(Ordering::SeqCst) < 3
  }

  fn is_monitoring(&self) -> bool {
    self.heartbeats.load(Ordering::SeqCst) > 0
  }

  fn heartbeat(&self) {
    let hook = self.hooks.lock().expect("hooks").pop_front();
    if let Some(hook) = hook {
      hook();
    }
    self.heartbeats.fetch_add(1, Ordering::SeqCst);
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
  registry.detector(&resource).map_or(0, |detector| detector.heartbeats.load(Ordering::SeqCst))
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
fn overlapping_removals_all_count() {
  let registry = registry(Counter::default);
  for _ in 0..HEARTBEATS {
    (0..=THREADS).for_each(|resource| registry.heartbeat(resource));
    thread::scope(|scope| {
      for thread in 0..THREADS {
        let registry = &registry;
        scope.spawn(move || {
          registry.remove(&thread);
          assert!(!registry.is_monitoring(&thread) && registry.is_available(&thread));
        });
      }
    });
    assert!(registry.is_monitoring(&THREADS), "nobody removed this one");
  }
  registry.reset();
  assert!((0..=THREADS).all(|resource| registry.detector(&resource).is_none()));
}

/// The second thread waits while the first one creates the detector, and then finds it. The count is shared, so a
/// heartbeat of a detector that was thrown away would show.
#[test]
fn overlapping_first_heartbeats_create_one_detector() {
  let (count, created) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (hook, reached, go) = pause();
  let hooks = Hooks::new(Mutex::new(VecDeque::from([hook])));
  let (factory_count, factory_created) = (count.clone(), created.clone());
  let registry = registry(move || {
    factory_created.fetch_add(1, Ordering::SeqCst);
    let hook = hooks.lock().expect("hooks").pop_front();
    if let Some(hook) = hook {
      hook();
    }
    Counter { heartbeats: factory_count.clone(), ..Counter::default() }
  });
  let (second, second_is_done) = sync_channel(THREADS);
  thread::scope(|scope| {
    scope.spawn(|| registry.heartbeat(7));
    wait(&reached);
    for _ in 1..THREADS {
      let second = second.clone();
      let registry = &registry;
      scope.spawn(move || {
        registry.heartbeat(7);
        second.send(()).expect("the test listens");
      });
    }
    let early = second_is_done.recv_timeout(TestTime::dilated(Duration::from_millis(50)));
    assert_eq!(early, Err(RecvTimeoutError::Timeout), "a heartbeat went on before the detector was registered");
    assert!(!registry.is_monitoring(&7) && registry.is_available(&7), "looking does not wait");
    go.send(()).expect("the first thread waits");
  });
  assert_eq!(created.load(Ordering::SeqCst), 1);
  assert_eq!(count.load(Ordering::SeqCst), THREADS);
  assert_eq!(registry.detector(&7).expect("a detector").address, "node-7");
}

/// The registry leaves overlapping heartbeats to the detector, and calls it once for each.
#[test]
fn overlapping_heartbeats_reach_the_detector_once_each() {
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

/// The lock of a creation is reentrant and does not keep out the calls that need none. What they change is lost,
/// because the table from before the creation comes back (`DefaultFailureDetectorRegistry.scala:52,66`).
#[test]
fn the_factory_and_a_new_detector_may_call_the_registry() {
  let own: Arc<Mutex<Weak<Registry>>> = Arc::new(Mutex::new(Weak::new()));
  let (hooks, factory_own) = (Hooks::default(), own.clone());
  let (factory_hooks, created) = (hooks.clone(), Arc::new(AtomicUsize::new(0)));
  let count = created.clone();
  let registry = registry(move || {
    if count.fetch_add(1, Ordering::SeqCst) == 1 {
      let registry = factory_own.lock().expect("the registry").upgrade().expect("the registry");
      assert!(!registry.is_monitoring(&0));
      registry.heartbeat(2);
      assert!(registry.is_monitoring(&2));
    }
    Counter { hooks: factory_hooks.clone(), ..Counter::default() }
  });
  *own.lock().expect("the registry") = Arc::downgrade(&registry);
  registry.heartbeat(1);
  let nested = Arc::downgrade(&registry);
  // The detector of resource 2, which the factory asks for, takes the empty hook.
  hooks.lock().expect("hooks").extend([
    Box::new(|| {}) as Hook,
    Box::new(move || {
      let registry = nested.upgrade().expect("the registry");
      registry.remove(&1);
      registry.reset();
      assert!(!registry.is_monitoring(&1));
    }),
  ]);
  registry.heartbeat(0);
  assert_eq!(created.load(Ordering::SeqCst), 3);
  assert_eq!([0, 1, 2].map(|resource| heartbeats(&registry, resource)), [1, 1, 0]);
}

/// A factory that panics leaves the lock, as the `finally` of Pekko does.
#[test]
fn a_factory_that_panics_leaves_the_registry_usable() {
  let fail = Mutex::new(true);
  let registry = registry(move || {
    assert!(!mem::take(&mut *fail.lock().unwrap_or_else(|poisoned| poisoned.into_inner())), "the factory fails once");
    Counter::default()
  });
  thread::scope(|scope| assert!(scope.spawn(|| registry.heartbeat(0)).join().is_err(), "the factory panics"));
  assert!(!registry.is_monitoring(&0));
  registry.heartbeat(0);
  assert_eq!(heartbeats(&registry, 0), 1);
}

/// A clock that the test sets.
#[derive(Clone, Default)]
struct SetClock(Arc<AtomicUsize>);

impl RemoteClockPort for SetClock {
  fn now_nanos(&self) -> u64 {
    self.0.load(Ordering::SeqCst) as u64
  }
}

#[test]
fn threads_share_a_deadline_detector() {
  let clock = SetClock::default();
  let factory_clock = clock.clone();
  let registry = DefaultFailureDetectorRegistry::new(
    move || {
      DeadlineFailureDetector::new(Duration::from_nanos(3), Duration::from_nanos(7), factory_clock.clone())
        .expect("valid settings")
    },
    |resource: &usize| resource.to_string(),
  );
  thread::scope(|scope| {
    for _ in 0..THREADS {
      scope.spawn(|| registry.heartbeat(0));
    }
  });
  assert!(registry.is_monitoring(&0));
  clock.0.store(9, Ordering::SeqCst);
  assert!(registry.is_available(&0));
  clock.0.store(10, Ordering::SeqCst);
  assert!(!registry.is_available(&0));
  registry.heartbeat(0);
  assert!(registry.is_available(&0));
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
  struct Dropping(Mutex<Option<OnDrop>>);
  impl FailureDetector for Dropping {
    fn is_available(&self) -> bool {
      true
    }
    fn is_monitoring(&self) -> bool {
      true
    }
    fn heartbeat(&self) {}
  }
  type DropRegistry = DefaultFailureDetectorRegistry<usize, Box<dyn Fn() -> Dropping + Send + Sync>, Dropping>;

  let registry: Arc<DropRegistry> =
    Arc::new(DefaultFailureDetectorRegistry::new(Box::new(|| Dropping(Mutex::new(None))), |resource| {
      resource.to_string()
    }));
  let dropped = Arc::new(AtomicUsize::new(0));
  let arm = || {
    registry.heartbeat(0);
    let detector = registry.detector(&0).expect("a detector");
    let empty = detector.0.lock().expect("slot").replace(OnDrop(Arc::downgrade(&registry), dropped.clone()));
    assert!(empty.is_none());
  };
  arm();
  registry.remove(&0);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
  arm();
  registry.reset();
  assert_eq!(dropped.load(Ordering::SeqCst), 2);
}
