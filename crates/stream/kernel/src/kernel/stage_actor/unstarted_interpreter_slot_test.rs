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

#[test]
fn drop_runs_tear_down_outside_lock_allowing_reentrant_access() {
  let reentered = Arc::new(AtomicBool::new(false));
  let cleanups = Arc::new(AtomicUsize::new(0));
  let shared_lock: Arc<LockCell<Option<Arc<UnstartedInterpreterSlot>>>> = Arc::new(LockCell::new(None));

  let reentered_flag = reentered.clone();
  let cleanup_counter = cleanups.clone();
  let lock_handle = shared_lock.clone();
  let actor =
    ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(3, "reentrant"))
      .with_on_stop_cleanup(Box::new(move || {
        cleanup_counter.fetch_add(1, Ordering::AcqRel);
        // Re-entrantly touch the outer lock and confirm no deadlock occurs during `Drop`.
        let held = lock_handle.with(|cell| cell.as_ref().map(|slot| slot.take().is_none()));
        assert!(held.is_none());
        reentered_flag.store(true, Ordering::Release);
      }));

  let slot = Arc::new(UnstartedInterpreterSlot::new(actor));
  shared_lock.with(|cell| *cell = Some(slot.clone()));
  let removed = shared_lock.with(Option::take);
  drop(slot);
  // Dropping the final `Arc` triggers `UnstartedInterpreterSlot::drop`, which must have released
  // its internal `LockCell` before invoking `tear_down()` and its cleanup callback.
  drop(removed);

  assert!(reentered.load(Ordering::Acquire));
  assert_eq!(cleanups.load(Ordering::Acquire), 1);
}
