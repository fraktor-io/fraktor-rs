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

//! A direct call on a suspended actor that is resumed meanwhile. The call is
//! refused, and it must put the cell back before it releases the actor's
//! `ctdLock`: a sender that gets the lock runs the mailbox at once, and a run
//! that finds the slot empty panics (invariant I1).

use alloc::string::String;
use portable_atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use crate::kernel::tests::{dilated, spawn_on_a_host_that_answers_usize_max};
use fraktor_actor_port::sync::LockFactory;

const CALLING_ID: &str = "calling-thread-dispatcher";

/// The context of the direct call. The test host counts its threads from 1.
const DIRECT_CALL: usize = usize::MAX - 1;

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Stops the direct call where it asks for its context. It has then seen the
/// suspended mailbox, and does not have the `ctdLock` yet.
struct StopsBeforeTheLock {
  epoch: Instant,
  is_there: AtomicBool,
  may_go_on: AtomicBool,
}

impl ShardBoundary for StopsBeforeTheLock {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }

  /// Only the thread of the direct call gets here: the host names all others.
  fn reentry_context_id(&self) -> Option<usize> {
    self.is_there.store(true, Ordering::SeqCst);
    wait_until("the direct call may go on", || self.may_go_on.load(Ordering::SeqCst));
    Some(DIRECT_CALL)
  }
}

fn wait_until(what: &str, holds: impl Fn() -> bool) {
  let deadline = Instant::now() + dilated(Duration::from_secs(20));
  while !holds() {
    assert!(Instant::now() < deadline, "not in time: {what}");
    thread::yield_now();
  }
}

#[test]
fn a_refused_direct_call_puts_the_cell_back_before_it_releases_the_lock() {
  let boundary = Arc::new(StopsBeforeTheLock {
    epoch: Instant::now(),
    is_there: AtomicBool::new(false),
    may_go_on: AtomicBool::new(false),
  });
  let calling_thread = DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  let mut system = ActorSystem::with_setup("RefusedDirectCall", boundary.clone(), setup);
  let actor = system.actor_of(Props::new(|| Idle).with_dispatcher(CALLING_ID));
  system.run_until_idle();
  let mailbox = Arc::clone(actor.mailbox_endpoint().expect("the actor has a mailbox"));
  assert!(mailbox.suspend());

  let (weak, target) = (system.downgrade(), actor);
  let direct_call = spawn_on_a_host_that_answers_usize_max(move || {
    let reply = LockCell::new(SpinLockFactory.new_lock(), "SyncSetState::reply", SyncSetStateReply::Unprocessed);
    let request = Message::new("set the state");
    weak.run_sync_set_state_on_suspended(&target, request, Arc::new(reply)).is_err()
  });

  // A sender that is about to wait for the lock has the list of waiters. The
  // release of the direct call frees the lock and then stops at that list.
  let lock = &mailbox.ctd_lock;
  let cell_is_back = lock.waiters.with(|_| {
    lock.has_waiters.store(true, Ordering::SeqCst);
    wait_until("the direct call has seen the suspended mailbox", || boundary.is_there.load(Ordering::SeqCst));
    // The direct call takes the lock, and waits for the cell until it is resumed.
    let resumed = mailbox.with_cell_in_slot(|_| {
      boundary.may_go_on.store(true, Ordering::SeqCst);
      wait_until("the direct call has the lock", || lock.is_held_by(DIRECT_CALL));
      mailbox.resume()
    });
    assert_eq!(resumed, Some(true), "the mailbox is resumed while its actor is in the slot");
    wait_until("the direct call has released the lock", || !lock.is_held_by(DIRECT_CALL));
    mailbox.has_cell()
  });

  assert!(direct_call.join().expect("the direct call returns"), "the caller gets its request back");
  assert!(cell_is_back, "the lock was free while the refused direct call still had the cell");
}
