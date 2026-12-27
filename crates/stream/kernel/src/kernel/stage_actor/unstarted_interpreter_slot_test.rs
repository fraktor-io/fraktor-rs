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

//! Unit tests for [`UnstartedInterpreterSlot`], including `Drop` re-entrancy.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::UnstartedInterpreterSlot;
use crate::kernel::{
  attributes::DispatcherAttribute,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  sync::{Arc, LockCell},
};

#[test]
fn drop_tears_down_unstarted_interpreter_once() {
  let cleanups = Arc::new(AtomicUsize::new(0));
  let counter = cleanups.clone();
  let actor =
    ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(1, "unstarted"))
      .with_on_stop_cleanup(Box::new(move || {
        counter.fetch_add(1, Ordering::AcqRel);
      }));
  let slot = UnstartedInterpreterSlot::new(actor);
  drop(slot);
  assert_eq!(cleanups.load(Ordering::Acquire), 1);
}

#[test]
fn drop_after_take_is_a_noop() {
  let cleanups = Arc::new(AtomicUsize::new(0));
  let counter = cleanups.clone();
  let actor =
    ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(2, "started"))
      .with_on_stop_cleanup(Box::new(move || {
        counter.fetch_add(1, Ordering::AcqRel);
      }));
  let slot = UnstartedInterpreterSlot::new(actor);
  let taken = slot.take();
  assert!(taken.is_some());
  assert!(slot.take().is_none());
  drop(slot);
  assert_eq!(cleanups.load(Ordering::Acquire), 0);
}

/// The default lock, which also shows whether one of its sections is running.
struct ObservedLock {
  lock: Box<dyn RawLock>,
  inside: Arc<AtomicBool>,
}

impl ObservedLock {
  fn observed(&self, section: &mut dyn FnMut()) {
    self.inside.store(true, Ordering::Release);
    section();
    self.inside.store(false, Ordering::Release);
  }
}

// SAFETY: every section runs inside a section of `lock`, which keeps the contract of `RawLock`.
unsafe impl RawLock for ObservedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.lock.lock(&mut || self.observed(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.lock.try_lock(&mut || self.observed(section))
  }
}

#[test]
fn drop_runs_tear_down_outside_lock_allowing_reentrant_access() {
  let inside = Arc::new(AtomicBool::new(false));
  let cleanups = Arc::new(AtomicUsize::new(0));
  let sibling_cleanups = Arc::new(AtomicUsize::new(0));
  let waiting: Arc<LockCell<Option<UnstartedInterpreterSlot>>> = Arc::new(LockCell::new(None));

  let sibling_counter = sibling_cleanups.clone();
  let sibling =
    ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(4, "sibling"))
      .with_on_stop_cleanup(Box::new(move || {
        sibling_counter.fetch_add(1, Ordering::AcqRel);
      }));

  let cleanup_counter = cleanups.clone();
  let slot_lock = inside.clone();
  let waiting_slots = waiting.clone();
  let actor =
    ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(3, "reentrant"))
      .with_on_stop_cleanup(Box::new(move || {
        assert!(!slot_lock.load(Ordering::Acquire), "tear_down ran inside the lock of its slot");
        let sibling = waiting_slots.with(Option::take).expect("the sibling still waits while tear_down runs");
        drop(sibling);
        cleanup_counter.fetch_add(1, Ordering::AcqRel);
      }));

  let lock = ObservedLock { lock: SpinLockFactory.new_lock(), inside };
  let slot = UnstartedInterpreterSlot { slot: LockCell::with_lock(Box::new(lock), Some(Box::new(actor))) };
  waiting.with(|cell| *cell = Some(UnstartedInterpreterSlot::new(sibling)));
  drop(slot);

  assert_eq!(cleanups.load(Ordering::Acquire), 1);
  assert_eq!(sibling_cleanups.load(Ordering::Acquire), 1, "the slot taken during tear_down tears down as well");
  assert!(waiting.with(|cell| cell.is_none()));
}
