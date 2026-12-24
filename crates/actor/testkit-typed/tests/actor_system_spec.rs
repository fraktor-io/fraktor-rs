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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/.../actor/typed/internal/ActorSystemSpec.scala`.
//!
//! Eleven of the 12 cases are ported here (L74, L92, L103, L126, L141, L147,
//! L155, L165, L172, L180, L187). L137 is `pending` in Pekko and stays
//! unported.

use std::any::Any;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::ActorSystemTerminateReason;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageException;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
  props::{MailboxSelector, Props},
};
use fraktor_testkit_typed::{behavior_test_kit::TestInbox, TestKitSettings};

const SUITE: &str = "adapter";

struct Probe {
  message: String,
  reply_to: ActorRef<String>,
}

fn new_system<T: Send + 'static>(name: &str, behavior: Behavior<T>) -> ActorSystem<T> {
  ActorSystem::new(behavior, &format!("{SUITE}-{name}"), Arc::new(ChannelBoundary::new()))
}

/// Asserts that the coordinated shutdown of `sys` ran because the system was
/// terminated.
fn assert_shut_down_by_terminate<T: Send + 'static>(sys: &ActorSystem<T>) {
  let shutdown = sys.classic().extension(&CoordinatedShutdownId).expect("the coordinated shutdown has run");
  let reason: Arc<dyn Any> = shutdown.shutdown_reason().expect("the coordinated shutdown has a reason");
  assert!(reason.is::<ActorSystemTerminateReason>(), "the system was terminated");
}

// internal/ActorSystemSpec.scala L74-89:
// "start the guardian actor and terminate when it terminates"
#[test]
fn starts_the_guardian_actor_and_terminates_when_it_terminates() {
  let sys = new_system(
    "a",
    Behaviors::receive_message(|p: Probe| {
      p.reply_to.tell(p.message);
      Behaviors::stopped()
    }),
  );
  let inbox = TestInbox::<String>::named("a");

  sys.tell(Probe { message: String::from("hello"), reply_to: inbox.actor_ref().clone() });
  sys.classic().downgrade().run_until_idle();

  assert_eq!(inbox.receive_all(), ["hello"]);
  assert!(
    matches!(sys.when_terminated().result(), Some(Ok(_))),
    "system must terminate normally when its guardian stops"
  );
  assert_shut_down_by_terminate(&sys);
}

// internal/ActorSystemSpec.scala L92-101:
// "shutdown if guardian shuts down immediately"
#[test]
fn shuts_down_if_guardian_shuts_down_immediately() {
  let sys = new_system("shutdown", Behaviors::receive_message(|_: ()| Behaviors::stopped()));

  sys.tell(());
  sys.classic().downgrade().run_until_idle();

  assert!(
    matches!(sys.when_terminated().result(), Some(Ok(_))),
    "system must terminate normally when guardian stops immediately"
  );
}

// internal/ActorSystemSpec.scala L103-124:
// "terminate the guardian actor"
#[test]
fn terminates_the_guardian_actor() {
  let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
  let setup_log = Arc::clone(&log);
  let sys = new_system(
    "terminate",
    Behaviors::setup::<(), _>(move |_| {
      setup_log.lock().expect("lock log").push("started");
      let stop_log = Arc::clone(&setup_log);
      Behaviors::receive_signal(move |_, signal| {
        if matches!(signal, Signal::PostStop) {
          stop_log.lock().expect("lock log").push("done");
        }
        Behaviors::same()
      })
    }),
  );

  sys.classic().downgrade().run_until_idle();
  assert_eq!(*log.lock().expect("lock log"), vec!["started"]);

  let terminated = sys.terminate();
  sys.classic().downgrade().run_until_idle();
  assert!(matches!(terminated.result(), Some(Ok(_))), "system must complete termination normally");
  assert_shut_down_by_terminate(&sys);
  assert_eq!(*log.lock().expect("lock log"), vec!["started", "done"]);
}

// internal/ActorSystemSpec.scala L126-135:
// "be able to terminate immediately"
#[test]
fn terminates_immediately() {
  let sys = new_system("terminate", Behaviors::receive_message(|_: Probe| Behaviors::unhandled()));

  let terminated = sys.terminate();
  sys.classic().downgrade().run_until_idle();
  assert!(matches!(terminated.result(), Some(Ok(_))), "system must be able to terminate immediately and normally");
}

// internal/ActorSystemSpec.scala L141-145:
// "have a name"
#[test]
fn has_a_name() {
  let sys = new_system("name", Behaviors::empty::<String>());
  assert_eq!(sys.name(), "adapter-name");
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

struct SteppableClockBoundary {
  inner: ChannelBoundary,
  now: Mutex<Duration>,
}

impl SteppableClockBoundary {
  fn new(start: Duration) -> Self {
    Self { inner: ChannelBoundary::new(), now: Mutex::new(start) }
  }

  fn advance(&self, delta: Duration) {
    *self.now.lock().expect("lock clock") += delta;
  }
}

impl ShardBoundary for SteppableClockBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(*self.now.lock().expect("lock clock"))
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }
}

// internal/ActorSystemSpec.scala L147-153:
// "report its uptime"
#[test]
fn reports_its_uptime() {
  let boundary = Arc::new(SteppableClockBoundary::new(Duration::from_secs(10)));
  let sys = ActorSystem::new(Behaviors::empty::<String>(), &format!("{SUITE}-uptime"), boundary.clone());
  assert!(sys.uptime() < 1, "uptime right after the start: {}", sys.uptime());
  boundary.advance(Duration::from_millis(1000));
  assert!(sys.uptime() >= 1, "uptime after a second: {}", sys.uptime());
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L155-163:
// "have a working thread factory"
//
// Pekko completes a promise on the new thread and waits for its future;
// the port sends the value over a channel and waits for it.
#[test]
fn has_a_working_thread_factory() {
  let sys = new_system("thread", Behaviors::empty::<String>());
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(3));
  let (sender, receiver) = mpsc::channel();
  let task = move || sender.send(42).expect("the test waits for the value");
  sys.thread_factory().new_thread(Box::new(task)).start().expect("the platform starts a thread");
  assert_eq!(receiver.recv_timeout(timeout), Ok(42));
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L165-170:
// "be able to run Futures"
//
// Pekko runs `Future(42)` on the system's execution context; the port runs
// the computation on it and sends the value over a channel.
#[test]
fn is_able_to_run_futures() {
  let sys = new_system("futures", Behaviors::empty::<String>());
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(3));
  let caller_thread = thread::current().id();
  let (started_tx, started_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (sender, receiver) = mpsc::channel();
  sys.execution_context().execute(Box::new(move || {
    let worker_thread = thread::current().id();
    let worker_name = thread::current().name().unwrap_or("").to_string();
    started_tx.send((worker_thread, worker_name)).expect("send worker info");
    release_rx.recv_timeout(timeout).expect("caller releases gate");
    sender.send(42).expect("the test waits for the value");
  }));
  let (worker_thread, worker_name) = started_rx.recv_timeout(timeout).expect("task ran off-thread");
  assert_ne!(worker_thread, caller_thread, "execution_context must not run on the caller thread");
  assert!(
    worker_name.starts_with("adapter-futures-pekko.actor.default-dispatcher-"),
    "unexpected worker thread name: {worker_name:?}"
  );
  release_tx.send(()).expect("release worker");
  assert_eq!(receiver.recv_timeout(timeout), Ok(42));
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L172-178:
// "not allow null messages"
//
// Pekko's `sys ! null` throws before delivery. A Rust message cannot be null,
// so the port sends `None` through `try_tell`, which refuses it with the same
// exception.
#[test]
fn does_not_allow_null_messages() {
  let sys = new_system("null-messages", Behaviors::empty::<String>());
  let error = sys.try_tell(None).expect_err("a None message is refused");
  assert_eq!(error, InvalidMessageException::null_message());
  assert_eq!(error.to_string(), "[null] is not an allowed message");
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L180-184:
// "return default address "
#[test]
fn returns_default_address() {
  let sys = new_system("address", Behaviors::empty::<String>());
  assert_eq!(sys.path().root().address(), &Address::new("fraktor", "adapter-address"));
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

/// What a guardian on some props did with six numbers sent before it ran.
#[derive(Debug, PartialEq, Eq)]
struct GuardianOutcome {
  handled: Vec<u32>,
  dead_letters: usize,
}

/// Starts a system whose guardian runs on `props` and records the number it
/// is sent, sends it six numbers before it runs again, and returns what it handled
/// and how many messages went to dead letters meanwhile.
fn outcome_of_a_guardian_on(name: &str, props: Props) -> GuardianOutcome {
  let handled: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&handled);
  let guardian = Behaviors::receive_message(move |number: u32| {
    record.lock().expect("lock handled").push(number);
    Behaviors::same()
  });
  let sys = ActorSystem::with_props(guardian, &format!("{SUITE}-{name}"), Arc::new(ChannelBoundary::new()), props);
  let dead_letters = Arc::new(Mutex::new(0_usize));
  let count = Arc::clone(&dead_letters);
  let listener =
    sys.classic().downgrade().function_ref("dead-letters", move |_: Option<&ClassicActorRef>, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some() {
        *count.lock().expect("lock dead letters") += 1;
      }
    });
  assert!(sys.classic().event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  // The message that starts the guardian takes a place in its mailbox too.
  sys.classic().downgrade().run_until_idle();
  for number in 1..=6 {
    sys.tell(number);
  }
  sys.classic().downgrade().run_until_idle();
  let dead_letters = *dead_letters.lock().expect("lock dead letters");
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
  let handled = handled.lock().expect("lock handled").clone();
  GuardianOutcome { handled, dead_letters }
}

// internal/ActorSystemSpec.scala L187-208:
// "use a custom mailbox type for the user guardian"
//
// Pekko's guardian answers the class name of its message queue,
// `BoundedMailbox$MessageQueue`. The port has no queue classes to name, so
// the test observes what the bounded mailbox of capacity 5 does: of six
// messages sent while the guardian waits, the sixth goes to dead letters.
// The guardian on the default mailbox handles all six.
#[test]
fn uses_a_custom_mailbox_type_for_the_user_guardian() {
  assert_eq!(
    outcome_of_a_guardian_on("guardian-mailbox", MailboxSelector::bounded(5).into()),
    GuardianOutcome { handled: vec![1, 2, 3, 4, 5], dead_letters: 1 }
  );
  assert_eq!(
    outcome_of_a_guardian_on("guardian-default-mailbox", Props::empty()),
    GuardianOutcome { handled: vec![1, 2, 3, 4, 5, 6], dead_letters: 0 }
  );
}
