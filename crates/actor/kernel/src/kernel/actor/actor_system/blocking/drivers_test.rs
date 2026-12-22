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

//! Unit tests for the contexts whose blocking waits may drive a system.

use core::time::Duration;

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::{blocking::WaitDeadline, ActorSystem};
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::supervision::ActorError;
use std::thread;
struct CountingActor {
  received: Arc<AtomicUsize>,
}

impl Actor for CountingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system with an actor that counts what it receives, and a message on
/// its way to it that only a drive delivers.
fn system_with_a_pending_message(name: &str) -> (ActorSystem, Arc<AtomicUsize>) {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let received = Arc::new(AtomicUsize::new(0));
  let target: ActorRef = system.actor_of(Props::new({
    let received = Arc::clone(&received);
    move || CountingActor { received: Arc::clone(&received) }
  }));
  system.run_until_idle();
  target.tell("ping", system.dead_letters());
  (system, received)
}

#[test]
fn a_context_that_did_not_attach_does_not_drive_the_system() {
  let (system, received) = system_with_a_pending_message("WaitDriversUnattached");

  let completed = system
    .when_terminated()
    .wait_drivers()
    .drive_until(WaitDeadline::after(Duration::from_millis(20)), || received.load(Ordering::SeqCst) == 1);

  assert!(!completed);
  assert_eq!(received.load(Ordering::SeqCst), 0, "the message waits for the system's driver");
}

#[test]
fn an_attached_context_drives_the_system_until_the_wait_completes() {
  let (system, received) = system_with_a_pending_message("WaitDriversAttached");
  system.attach_wait_driver();

  let completed = system
    .when_terminated()
    .wait_drivers()
    .drive_until(WaitDeadline::after(Duration::from_secs(5)), || received.load(Ordering::SeqCst) == 1);

  assert!(completed);
  assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[test]
fn attaching_on_another_thread_does_not_let_this_thread_drive() {
  let (system, received) = system_with_a_pending_message("WaitDriversOtherThread");
  let wait_drivers = Arc::clone(system.when_terminated().wait_drivers());
  let handle = system.downgrade();
  thread::scope(|scope| {
    scope.spawn(|| wait_drivers.attach(&handle));
  });

  let completed =
    wait_drivers.drive_until(WaitDeadline::after(Duration::from_millis(20)), || received.load(Ordering::SeqCst) == 1);

  assert!(!completed);
  assert_eq!(received.load(Ordering::SeqCst), 0);
}
