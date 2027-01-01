// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

mod shutdown_hook_registry_mbt_test;
mod shutdown_hook_thread_mbt_test;

use alloc::boxed::Box;
use core::time::Duration;
use std::{
  panic,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Barrier, Mutex,
  },
  thread,
};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId};

use super::ShutdownHookRegistry;
use crate::tests::{dilated, in_a_child_process};

#[test]
fn add_remove_and_run_once_semantics() {
  let registry = ShutdownHookRegistry::new();
  let counter = Arc::new(AtomicUsize::new(0));

  let c1 = Arc::clone(&counter);
  let id1 = registry
    .add_hook(
      "hook-1",
      Box::new(move || {
        c1.fetch_add(1, Ordering::AcqRel);
      }),
    )
    .unwrap();
  let c2 = Arc::clone(&counter);
  let id2 = registry
    .add_hook(
      "hook-2",
      Box::new(move || {
        c2.fetch_add(10, Ordering::AcqRel);
      }),
    )
    .unwrap();

  assert!(registry.remove_hook(id1).unwrap());
  assert!(!registry.remove_hook(id1).unwrap());

  assert!(registry.run_hooks(), "first run_hooks initiates shutdown");
  assert_eq!(counter.load(Ordering::Acquire), 10, "only non-removed hook must execute");

  assert!(!registry.run_hooks(), "second run_hooks is a no-op");
  assert_eq!(counter.load(Ordering::Acquire), 10);

  assert_eq!(registry.add_hook("late", Box::new(|| {})), Err(ShutdownHookError::ShutdownInProgress));
  assert_eq!(registry.remove_hook(id2), Err(ShutdownHookError::ShutdownInProgress));
}

#[test]
fn panicking_hook_does_not_prevent_other_hooks_from_running() {
  let registry = ShutdownHookRegistry::new();
  let survived = Arc::new(AtomicBool::new(false));
  let survived_clone = Arc::clone(&survived);

  registry.add_hook("panicker", Box::new(|| panic!("boom in shutdown hook"))).unwrap();
  registry.add_hook("survivor", Box::new(move || survived_clone.store(true, Ordering::Release))).unwrap();

  assert!(registry.run_hooks());
  assert!(survived.load(Ordering::Acquire));
}

#[test]
fn multiple_hooks_execute_concurrently() {
  let registry = ShutdownHookRegistry::new();
  let barrier = Arc::new(Barrier::new(2));
  let finished = Arc::new(AtomicUsize::new(0));

  for index in 0..2 {
    let barrier = Arc::clone(&barrier);
    let finished = Arc::clone(&finished);
    registry
      .add_hook(
        &format!("concurrent-{index}"),
        Box::new(move || {
          barrier.wait();
          finished.fetch_add(1, Ordering::AcqRel);
        }),
      )
      .unwrap();
  }

  assert!(registry.run_hooks());
  assert_eq!(finished.load(Ordering::Acquire), 2);
}

#[test]
fn reentrant_add_and_remove_from_running_hook_return_shutdown_in_progress() {
  let registry = Arc::new(ShutdownHookRegistry::new());
  let add_result = Arc::new(Mutex::new(None));
  let remove_result = Arc::new(Mutex::new(None));

  let reg_clone = Arc::clone(&registry);
  let add_clone = Arc::clone(&add_result);
  let remove_clone = Arc::clone(&remove_result);
  let id = registry
    .add_hook(
      "reentrant",
      Box::new(move || {
        *add_clone.lock().unwrap() = Some(reg_clone.add_hook("nested", Box::new(|| {})));
        *remove_clone.lock().unwrap() = Some(reg_clone.remove_hook(ShutdownHookId::new(1)));
      }),
    )
    .unwrap();
  let _ = id;

  assert!(registry.run_hooks());
  assert_eq!(*add_result.lock().unwrap(), Some(Err(ShutdownHookError::ShutdownInProgress)));
  assert_eq!(*remove_result.lock().unwrap(), Some(Err(ShutdownHookError::ShutdownInProgress)));
}

#[test]
fn second_trigger_waits_until_running_hooks_finish() {
  let registry = Arc::new(ShutdownHookRegistry::new());
  let (started_tx, started_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  registry
    .add_hook(
      "slow",
      Box::new(move || {
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
      }),
    )
    .unwrap();

  let first_registry = Arc::clone(&registry);
  let first = thread::spawn(move || first_registry.run_hooks());
  started_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("hook started");

  let (second_tx, second_rx) = mpsc::channel();
  let (entered_tx, entered_rx) = mpsc::channel();
  let second_registry = Arc::clone(&registry);
  let second = thread::spawn(move || {
    entered_tx.send(()).unwrap();
    second_tx.send(second_registry.run_hooks()).unwrap();
  });
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("second trigger thread started");
  assert!(
    second_rx.recv_timeout(dilated(Duration::from_millis(100))).is_err(),
    "a second trigger must not return while hooks are still running"
  );

  release_tx.send(()).unwrap();
  assert_eq!(second_rx.recv_timeout(dilated(Duration::from_secs(5))), Ok(false));
  assert!(first.join().unwrap());
  second.join().unwrap();
}

#[test]
fn trigger_from_inside_a_running_hook_returns_without_waiting() {
  let registry = Arc::new(ShutdownHookRegistry::new());
  let results = Arc::new(Mutex::new(Vec::new()));
  for name in ["coordinator-hook", "worker-hook"] {
    let registry_inside = Arc::clone(&registry);
    let results = Arc::clone(&results);
    registry.add_hook(name, Box::new(move || results.lock().unwrap().push(registry_inside.run_hooks()))).unwrap();
  }

  assert!(registry.run_hooks());
  assert_eq!(*results.lock().unwrap(), vec![false, false]);
}

#[test]
fn hook_name_with_nul_byte_still_runs_every_hook() {
  let registry = ShutdownHookRegistry::new();
  let counter = Arc::new(AtomicUsize::new(0));
  for name in ["plain", "bad\0name"] {
    let counter = Arc::clone(&counter);
    registry
      .add_hook(
        name,
        Box::new(move || {
          counter.fetch_add(1, Ordering::AcqRel);
        }),
      )
      .unwrap();
  }

  assert!(registry.run_hooks());
  assert_eq!(counter.load(Ordering::Acquire), 2);
}

struct PanicOnDrop;

impl Drop for PanicOnDrop {
  fn drop(&mut self) {
    panic!("panic while dropping a shutdown hook panic payload");
  }
}

#[test]
fn panic_payload_that_panics_on_drop_does_not_stop_other_hooks() {
  let registry = ShutdownHookRegistry::new();
  let counter = Arc::new(AtomicUsize::new(0));
  for name in ["coordinator-payload", "worker-payload"] {
    registry.add_hook(name, Box::new(|| panic::panic_any(PanicOnDrop))).unwrap();
    let counter = Arc::clone(&counter);
    registry
      .add_hook(
        &format!("{name}-survivor"),
        Box::new(move || {
          counter.fetch_add(1, Ordering::AcqRel);
        }),
      )
      .unwrap();
  }

  assert!(registry.run_hooks());
  assert_eq!(counter.load(Ordering::Acquire), 2);
}

/// A panic payload that counts its drops on `drops` and, while `remaining`
/// is above zero, panics with the next link when dropped.
struct PanicChain {
  remaining: usize,
  drops: Arc<AtomicUsize>,
}

impl Drop for PanicChain {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.remaining > 0 {
      panic::panic_any(PanicChain { remaining: self.remaining - 1, drops: Arc::clone(&self.drops) });
    }
  }
}

#[test]
fn a_hook_payload_drops_once_and_what_its_drop_throws_is_leaked() {
  let registry = ShutdownHookRegistry::new();
  let drops = Arc::new(AtomicUsize::new(0));
  for name in ["coordinator-chain", "worker-chain"] {
    let thrown = Arc::clone(&drops);
    registry.add_hook(name, Box::new(move || panic::panic_any(PanicChain { remaining: 3, drops: thrown }))).unwrap();
  }

  assert!(registry.run_hooks());
  assert_eq!(drops.load(Ordering::SeqCst), 2, "each caught payload drops once");
  assert_eq!(Arc::strong_count(&drops), 3, "the payloads their drops threw are leaked, not dropped");
}

#[test]
fn every_hook_runs_on_a_dedicated_named_thread_not_the_caller() {
  let registry = ShutdownHookRegistry::new();
  let caller_id = thread::current().id();
  let seen = Arc::new(Mutex::new(Vec::new()));

  for name in ["hook-alpha", "hook-beta"] {
    let seen = Arc::clone(&seen);
    let expected_name = name.to_owned();
    registry
      .add_hook(
        name,
        Box::new(move || {
          let current = thread::current();
          seen.lock().unwrap().push((expected_name, current.id(), current.name().map(str::to_owned)));
        }),
      )
      .unwrap();
  }

  assert!(registry.run_hooks());
  let seen = seen.lock().unwrap();
  assert_eq!(seen.len(), 2, "calling thread must wait for every hook to finish");
  let mut ids = Vec::new();
  for (expected_name, id, actual_name) in seen.iter() {
    assert_ne!(*id, caller_id, "hook {expected_name} must not run on the calling thread");
    assert_eq!(actual_name.as_deref(), Some(expected_name.as_str()));
    ids.push(*id);
  }
  assert_ne!(ids[0], ids[1], "each hook must run on its own thread");
}

/// What a hook holds may panic as it goes, which fails nobody in Pekko (#4089).
#[test]
fn the_hooks_that_never_ran_keep_their_panics_inside() {
  in_a_child_process(module_path!(), "the_hooks_that_never_ran_keep_their_panics_inside", |bombs| {
    bombs.go_with(3, || {
      let registry = ShutdownHookRegistry::new();
      for name in ["one", "two", "three"] {
        let held = bombs.bomb();
        registry.add_hook(name, Box::new(move || held.touch())).expect("no shutdown runs");
      }
      registry
    });
  });
}
