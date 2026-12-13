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

//! A thread that drives the system while another thread runs an actor of the
//! calling-thread dispatcher on its own `tell` (#259).
//!
//! Pekko's `CallingThreadDispatcher` keeps a lock per actor
//! (`CallingThreadDispatcher.scala:310-336`); a thread that drives other
//! work is never refused because some actor runs on another thread. The
//! port's sender holds the system's permit while it runs the actor, so a
//! thread that drives the system meanwhile must wait for it, not fail.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const WAIT: Duration = Duration::from_secs(5);

/// Signals that it handles a message, then waits until it is let go.
struct Holds {
  entered: Mutex<Sender<()>>,
  release: Mutex<Receiver<()>>,
}

impl Actor for Holds {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.lock().unwrap().send(()).unwrap();
    self
      .release
      .lock()
      .unwrap()
      .recv_timeout(TestTimeFactor::from_env().dilated(WAIT))
      .expect("the test lets the actor go");
    Ok(())
  }
}

#[test]
fn driving_the_system_while_another_thread_runs_a_calling_thread_actor_does_not_block() {
  let mut spec = FraktorSpec::new("CallingThreadDriveTest");
  let (entered_sender, entered) = channel();
  let (release, release_receiver) = channel();
  let parts = Arc::new(Mutex::new(Some((Mutex::new(entered_sender), Mutex::new(release_receiver)))));
  let props = Props::new(move || {
    let (entered, release) = parts.lock().unwrap().take().expect("the actor starts once");
    Holds { entered, release }
  })
  .with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
  let target = spec.system_mut().actor_of(props);
  spec.system_mut().run_until_idle();

  let sender = thread::spawn({
    let target = target.clone();
    move || target.tell("hold", target.clone())
  });
  entered.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("the sending thread runs the actor");

  let (started, driving) = channel();
  let (finished, driven) = channel();
  let system = spec.system().downgrade();
  let driver = thread::spawn(move || {
    started.send(()).unwrap();
    let outcome = catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
    finished.send(outcome.is_ok()).unwrap();
  });
  driving.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("the driving thread starts");
  let outcome = driven
    .recv_timeout(TestTimeFactor::from_env().dilated(WAIT))
    .expect("the drive must not block on an unrelated calling-thread actor");

  release.send(()).unwrap();
  driver.join().unwrap();
  sender.join().expect("the sending thread ends");
  assert!(outcome, "the driving thread failed while the sending thread ran the actor");
  spec.terminate();
}

/// Counts the messages it handles, and queues two follow-up messages when
/// invoked with `"queue_two"` (used inside `receive_directly` where the cell
/// is out so the self-sends stay queued for `run_one`).
struct Counts {
  handled: Arc<Mutex<usize>>,
}

impl Actor for Counts {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "queue_two" {
      context.self_ref().tell(1_i32, context.self_ref());
      context.self_ref().tell(2_i32, context.self_ref());
      return Ok(());
    }
    *self.handled.lock().unwrap() += 1;
    Ok(())
  }
}

#[test]
fn one_drive_step_runs_one_message_of_a_calling_thread_actor() {
  // Two messages queued while the actor's cell is out (`receive_directly`)
  // wait for the manual driver. A `run_one` that then runs the actor handles
  // one of them and leaves the other for the next step, as it does for any
  // actor (#259, #1831).
  let mut spec = FraktorSpec::new("CallingThreadDriveStepTest");
  let handled = Arc::new(Mutex::new(0));
  let target = spec.system_mut().actor_of(
    Props::new({
      let handled = Arc::clone(&handled);
      move || Counts { handled: Arc::clone(&handled) }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
  );
  spec.system_mut().run_until_idle();

  let sender = spec.system().dead_letters();
  spec.system().downgrade().receive_directly(&target, Message::new("queue_two"), sender);
  assert_eq!(*handled.lock().unwrap(), 0, "the messages waited for the driver");

  spec.system_mut().run_one();
  assert_eq!(*handled.lock().unwrap(), 1, "one step ran the whole mailbox");
  spec.system_mut().run_until_idle();
  assert_eq!(*handled.lock().unwrap(), 2);
  spec.terminate();
}
