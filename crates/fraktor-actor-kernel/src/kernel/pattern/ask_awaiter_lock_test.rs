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

//! The waker of a task that awaits an ask is cloned, dropped and woken only
//! while the ask's lock is free (#2449): a waker's clone and drop are code
//! the ask does not own, and one that takes the ask's lock again would never
//! return if the ask held it.

use core::task::{RawWaker, RawWakerVTable, Waker};
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc as StdArc, Mutex};

use super::super::{AskDeadline, AskSlot};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{manual_deadline, ChannelBoundary, MANUAL_ASK_TIMER};

/// Looks at the ask's lock whenever one of its wakers is cloned, dropped or
/// woken, and counts the times the lock was held.
struct LockProbe {
  slot: Arc<AskSlot>,
  calls: AtomicUsize,
  under_lock: AtomicUsize,
}

impl LockProbe {
  fn look(&self) {
    self.calls.fetch_add(1, Ordering::SeqCst);
    if self.slot.try_with(|_| ()).is_none() {
      self.under_lock.fetch_add(1, Ordering::SeqCst);
    }
  }
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

fn raw(probe: *const LockProbe) -> RawWaker {
  RawWaker::new(probe.cast(), &VTABLE)
}

unsafe fn clone(data: *const ()) -> RawWaker {
  let probe = data.cast::<LockProbe>();
  // SAFETY: `data` comes from `StdArc::into_raw` in `waker`, and each waker
  // holds one strong count of it.
  unsafe {
    (*probe).look();
    StdArc::increment_strong_count(probe);
  }
  raw(probe)
}

unsafe fn wake(data: *const ()) {
  // SAFETY: as in `clone`; `wake` consumes the waker's count.
  unsafe {
    wake_by_ref(data);
    drop_waker(data);
  }
}

unsafe fn wake_by_ref(data: *const ()) {
  // SAFETY: as in `clone`.
  unsafe { (*data.cast::<LockProbe>()).look() };
}

unsafe fn drop_waker(data: *const ()) {
  let probe = data.cast::<LockProbe>();
  // SAFETY: as in `clone`; the drop releases the waker's count.
  unsafe {
    (*probe).look();
    StdArc::decrement_strong_count(probe);
  }
}

fn waker(probe: &StdArc<LockProbe>) -> Waker {
  // SAFETY: the vtable keeps one strong count per waker, taken here.
  unsafe { Waker::from_raw(raw(StdArc::into_raw(StdArc::clone(probe)))) }
}

#[test]
fn the_waker_of_an_awaiting_task_is_cloned_dropped_and_woken_outside_the_lock() {
  let mut system = ActorSystem::new("AskAwaiterLockSpec", Arc::new(ChannelBoundary::new()));
  let replier = StdArc::new(Mutex::new(None));
  let captured = StdArc::clone(&replier);
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| {
    *captured.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  });
  let deadline: AskDeadline = manual_deadline(Duration::from_secs(60), &responder, "&str");
  let handle =
    responder.start_ask_with("responder", deadline, MANUAL_ASK_TIMER, |replier| responder.tell("question", replier));
  system.run_until_idle();
  let probe = StdArc::new(LockProbe {
    slot: Arc::clone(&handle.slot),
    calls: AtomicUsize::new(0),
    under_lock: AtomicUsize::new(0),
  });

  assert!(handle.poll_result(&waker(&probe)).is_pending(), "the first poll keeps its waker");
  assert!(handle.poll_result(&waker(&probe)).is_pending(), "a second poll replaces the first waker");
  handle.release_awaiter();
  assert!(handle.poll_result(&waker(&probe)).is_pending(), "a poll after the release keeps a waker again");
  let sender = replier.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
  sender.expect("the responder kept the ask's sender").tell("reply", responder.clone());
  assert!(handle.poll_result(&waker(&probe)).is_ready(), "a poll of the settled ask keeps no waker");

  assert!(probe.calls.load(Ordering::SeqCst) >= 12, "every path ran: {}", probe.calls.load(Ordering::SeqCst));
  assert_eq!(probe.under_lock.load(Ordering::SeqCst), 0, "a waker was cloned, dropped or woken under the ask's lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the ask keeps no waker");
}
