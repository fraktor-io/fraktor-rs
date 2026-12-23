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

//! Unit tests for one run of a mailbox (design of #234, section 3.5): the
//! order of system and normal messages, the throughput and its deadline, the
//! end of a run, and the actor's slot (invariants I1, I7, I11 and I16).

use std::boxed::Box;
use std::format;
use std::panic;
use std::string::String;
use std::sync::Mutex;
use std::time::Duration;
use std::vec::Vec;

use portable_atomic::AtomicU64;
use portable_atomic::Ordering;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::Next;
use crate::kernel::dispatch::mailbox::RunOutcome;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::RunLimits;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::dispatch::Throughput;
use crate::kernel::dispatch::ThroughputDeadline;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_kernel_domain::dispatch::mailbox::WaitingRunWord;
use fraktor_actor_port::Clock;

use core::mem;
use std::sync::TryLockError;

impl<C> super::MailboxRun<C> {
  /// Returns the number of the run, for a replay that compares it with its
  /// model.
  pub(crate) fn number_for_replay(&self) -> Option<u64> {
    self.number.map(|number| WaitingRunWord::waiting(number).raw() / WaitingRunWord::NUMBER_UNIT)
  }
}

type Hook = Box<dyn FnMut(&Mailbox<Recorder>, u32) + Send>;

// Records what it handles. A Resume resumes the mailbox and a Terminate
// closes it, as the actor cell does. `on_message` runs inside `invoke`, as
// `receive` would, and may suspend the mailbox, as a failure does.
struct Recorder {
  log: Arc<Mutex<Vec<String>>>,
  on_message: Hook,
  enqueue_during_terminate: bool,
}

impl MailboxCell for Recorder {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    let value = *envelope.message().downcast_ref::<u32>().expect("a u32 message");
    self.log.lock().unwrap().push(format!("m{value}"));
    (self.on_message)(mailbox, value);
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, message: SystemMessage) {
    let entry = match message {
      | SystemMessage::Resume { .. } => {
        mailbox.resume();
        String::from("resume")
      },
      | SystemMessage::Terminate => {
        if self.enqueue_during_terminate {
          assert!(mailbox.system_enqueue(SystemMessage::Create).is_ok());
        }
        let drain = mailbox.close();
        format!("terminate, {} and {} to dead letters", drain.messages.len(), drain.system.len())
      },
      | other => format!("{other:?}"),
    };
    self.log.lock().unwrap().push(entry);
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "mailbox-run-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

struct Fixture {
  mailbox: Arc<Mailbox<Recorder>>,
  log: Arc<Mutex<Vec<String>>>,
}

impl Fixture {
  fn new(limits: RunLimits) -> Self {
    Self::with_hook(limits, Box::new(|_, _| {}))
  }

  fn with_hook(limits: RunLimits, on_message: Hook) -> Self {
    let log = Arc::new(Mutex::new(Vec::new()));
    let cell = Recorder { log: Arc::clone(&log), on_message, enqueue_during_terminate: false };
    let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    Self { mailbox: Arc::new(Mailbox::new(cell, queue, limits, &SpinLockFactory)), log }
  }

  fn send(&self, value: u32) {
    assert!(self.mailbox.enqueue(envelope(value)).is_ok(), "the mailbox is open");
  }

  fn send_system(&self, message: SystemMessage) {
    assert!(self.mailbox.system_enqueue(message).is_ok(), "the mailbox is open");
  }

  // Runs the mailbox, and runs it again while the run says so, as a pool
  // does. Returns how many runs it took.
  fn drive(&self) -> usize {
    let mut runs = 0;
    let mut next = Mailbox::try_schedule(&self.mailbox);
    while let Some(run) = next {
      runs += 1;
      // A mailbox that keeps asking to run without work spins a pool thread
      // (mutation R4 of the design, section 3.10).
      assert!(runs <= 100, "the mailbox keeps running: {:?}", self.log.lock().unwrap());
      next = match run.run(&mut (), None).outcome {
        | RunOutcome::Again(again) => Some(again),
        | RunOutcome::Idle => None,
      };
    }
    runs
  }

  fn log(&self) -> Vec<String> {
    mem::take(&mut *self.log.lock().unwrap())
  }
}

#[test]
fn a_run_handles_at_most_the_throughput_and_asks_to_run_again() {
  let fixture = Fixture::new(RunLimits::new(Throughput::new(2)));
  for value in 1..=5 {
    fixture.send(value);
  }

  let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");
  let RunOutcome::Again(run) = run.run(&mut (), None).outcome else { panic!("three messages are left") };
  assert_eq!(fixture.log(), ["m1", "m2"]);
  // The run that comes back still holds the scheduled bit, so nobody else
  // can schedule the mailbox meanwhile.
  assert!(Mailbox::try_schedule(&fixture.mailbox).is_none());
  let RunOutcome::Again(run) = run.run(&mut (), None).outcome else { panic!("one message is left") };
  assert_eq!(fixture.log(), ["m3", "m4"]);
  assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
  assert_eq!(fixture.log(), ["m5"]);
  assert!(Mailbox::try_schedule(&fixture.mailbox).is_none(), "nothing is left");
}

#[test]
fn a_throughput_of_zero_counts_as_one() {
  let fixture = Fixture::new(RunLimits::new(Throughput::new(0)));
  fixture.send(1);
  fixture.send(2);

  assert_eq!(fixture.drive(), 2);
  assert_eq!(fixture.log(), ["m1", "m2"]);
}

#[test]
fn waiting_system_messages_go_before_the_first_normal_message() {
  let fixture = Fixture::new(RunLimits::new(Throughput::new(5)));
  fixture.send(1);
  fixture.send_system(SystemMessage::Create);
  fixture.send_system(SystemMessage::Resume { cause: None });

  fixture.drive();

  assert_eq!(fixture.log(), ["Create", "resume", "m1"]);
}

// A system message sent while `receive` runs is handled before the next
// normal message (invariant I11): its flag stops the run from taking one.
#[test]
fn a_system_message_sent_during_receive_goes_before_the_next_message() {
  let fixture = Fixture::with_hook(
    RunLimits::new(Throughput::new(5)),
    Box::new(|mailbox, value| {
      if value == 1 {
        assert!(mailbox.system_enqueue(SystemMessage::Create).is_ok());
      }
    }),
  );
  fixture.send(1);
  fixture.send(2);

  fixture.drive();

  assert_eq!(fixture.log(), ["m1", "Create", "m2"]);
}

#[test]
fn a_suspended_mailbox_handles_only_system_messages_until_resumed() {
  let fixture = Fixture::with_hook(
    RunLimits::new(Throughput::new(5)),
    Box::new(|mailbox, value| {
      if value == 0 {
        mailbox.suspend();
      }
    }),
  );
  fixture.send(0);
  fixture.send(1);

  fixture.drive();
  assert_eq!(fixture.log(), ["m0"]);
  assert!(fixture.mailbox.is_suspended());
  // Suspended with only a normal message, the mailbox has no work to run for.
  assert!(Mailbox::try_schedule(&fixture.mailbox).is_none());

  fixture.send_system(SystemMessage::Resume { cause: None });
  fixture.drive();
  assert_eq!(fixture.log(), ["resume", "m1"]);
}

#[test]
fn terminate_closes_the_mailbox_and_the_run_stops() {
  let fixture = Fixture::new(RunLimits::new(Throughput::new(5)));
  // Exercise the system queue that close owns by sending after the drain starts.
  fixture.mailbox.with_cell_mut(|cell| cell.enqueue_during_terminate = true).unwrap();
  fixture.send_system(SystemMessage::Terminate);
  fixture.send(1);

  fixture.drive();

  assert_eq!(fixture.log(), ["terminate, 1 and 1 to dead letters"]);
  assert!(fixture.mailbox.is_closed());
  assert!(fixture.mailbox.enqueue(envelope(2)).is_err());
  assert!(Mailbox::try_schedule(&fixture.mailbox).is_none());
}

// A message that comes while the run is ending is picked up by the run's own
// second reservation (`lateMessageIsRescheduledTest` of the spec).
#[test]
fn a_message_that_comes_during_the_last_receive_runs_again() {
  let fixture = Fixture::with_hook(
    RunLimits::new(Throughput::new(1)),
    Box::new(|mailbox, value| {
      if value == 1 {
        assert!(mailbox.enqueue(envelope(2)).is_ok());
      }
    }),
  );
  fixture.send(1);

  let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");
  let RunOutcome::Again(run) = run.run(&mut (), None).outcome else { panic!("message 2 came during the run") };
  assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
  assert_eq!(fixture.log(), ["m1", "m2"]);
}

// Invariant I1: a run that finds the slot empty means another run of the same
// mailbox is going on.
#[test]
#[should_panic(expected = "invariant I1")]
fn a_run_without_the_actor_in_its_slot_panics() {
  let fixture = Fixture::new(RunLimits::new(Throughput::new(5)));
  fixture.send(1);
  let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");
  let _actor = fixture.mailbox.take_cell();

  let _ = run.run(&mut (), None).outcome;
}

// The actor is put back when `receive` panics, so the next run does not take
// the empty slot for a second runner.
#[test]
fn the_actor_is_put_back_when_receive_panics() {
  let fixture = Fixture::with_hook(
    RunLimits::new(Throughput::new(5)),
    Box::new(|_, value| {
      assert_ne!(value, 13, "receive fails on 13");
    }),
  );
  fixture.send(13);
  let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| run.run(&mut (), None).outcome));

  assert!(unwound.is_err());
  let actor = fixture.mailbox.take_cell();
  fixture.mailbox.put_back_cell(actor);
}

#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

// I7: once the deadline has passed, the run takes no further message, but
// always handles the one it took.
#[test]
fn a_run_stops_taking_messages_after_the_deadline() {
  let clock = Arc::new(HandClock::default());
  let ticking = Arc::clone(&clock);
  let limits = RunLimits::new(Throughput::new(10))
    .with_deadline(ThroughputDeadline::new(Duration::from_millis(2)).expect("two milliseconds is a deadline"), clock);
  let fixture = Fixture::with_hook(
    limits,
    Box::new(move |_, _| {
      ticking.0.fetch_add(1_500_000, Ordering::SeqCst);
    }),
  );
  for value in 1..=4 {
    fixture.send(value);
  }

  let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");
  let RunOutcome::Again(run) = run.run(&mut (), None).outcome else { panic!("messages are left") };
  // 1.5 ms after the first message, 3 ms after the second: past 2 ms.
  assert_eq!(fixture.log(), ["m1", "m2"]);
  assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
  assert_eq!(fixture.log(), ["m3", "m4"]);
}

// A deadline too far to add to the clock means no deadline, not a panic.
#[test]
fn a_deadline_of_duration_max_does_not_overflow() {
  let clock = Arc::new(HandClock::default());
  clock.0.store(1_000_000_000, Ordering::SeqCst);
  let deadline = ThroughputDeadline::new(Duration::MAX).expect("a deadline");
  let fixture = Fixture::new(RunLimits::new(Throughput::new(3)).with_deadline(deadline, clock));
  for value in 1..=3 {
    fixture.send(value);
  }

  assert_eq!(fixture.drive(), 1);
  assert_eq!(fixture.log(), ["m1", "m2", "m3"]);
}

#[test]
fn a_deadline_under_one_millisecond_counts_as_none() {
  assert_eq!(ThroughputDeadline::new(Duration::from_micros(999)), None);
  assert_eq!(ThroughputDeadline::new(Duration::ZERO), None);
  assert!(ThroughputDeadline::new(Duration::from_millis(1)).is_some());
}

// Unit tests for the end of a run that the actor panics out of, and for a
// run of a closed mailbox (design of #234, sections 11.11.2 and 11.11.8;
// `panicInvoke` and `panicSystem` of `specs/mailbox_scheduling.qnt`).
mod unwind {
  use crate::kernel::message;
  use std::boxed;
  use std::panic;
  use std::sync::Mutex;
  use std::vec::Vec;

  use crate::kernel::actor::actor_path::ActorPath;
  use crate::kernel::actor::actor_path::RootActorPath;
  use crate::kernel::actor::actor_ref::next_actor_ref;
  use crate::kernel::dispatch::calling_thread::ManualExecutor;
  use crate::kernel::dispatch::calling_thread::ManualTask;
  use crate::kernel::dispatch::mailbox::Mailbox;
  use crate::kernel::dispatch::mailbox::MailboxCell;
  use crate::kernel::dispatch::mailbox::MailboxRun;
  use crate::kernel::dispatch::mailbox::Next;
  use crate::kernel::dispatch::mailbox::RunOutcome;
  use crate::kernel::dispatch::message_queue::UnboundedQueue;
  use crate::kernel::dispatch::RestartCause;
  use crate::kernel::dispatch::RunLimits;
  use crate::kernel::dispatch::SystemMessage;
  use crate::kernel::dispatch::Throughput;
  use crate::kernel::executor::NoOpBoundary;
  use crate::kernel::message::Envelope;
  use crate::kernel::message::Message;
  use crate::kernel::sync::Arc;
  use crate::kernel::sync::SpinLockFactory;
  use fraktor_actor_kernel_domain::actor::Address;

  // Panics on the message 13 and on a Create, and records the rest.
  struct Fragile {
    seen: Arc<Mutex<Vec<u32>>>,
    system_seen: Vec<&'static str>,
    enqueue_during_failure: bool,
  }

  impl MailboxCell for Fragile {
    type Env<'a> = ();

    fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
      let value = *envelope.message().downcast_ref::<u32>().expect("a u32 message");
      assert_ne!(value, 13, "receive fails on 13");
      self.seen.lock().unwrap().push(value);
      Next::Continue
    }

    fn system_invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, message: SystemMessage) {
      match message {
        | SystemMessage::Create => {
          self.system_seen.push("attempt");
          if self.enqueue_during_failure {
            assert!(mailbox.system_enqueue(SystemMessage::Suspend).is_ok());
          }
          panic!("a system message fails");
        },
        | SystemMessage::Resume { cause: None } => self.system_seen.push("first old"),
        | SystemMessage::Resume { cause: Some(cause) } => {
          assert_eq!(cause.cause_name, "MailboxTail");
          assert_eq!(cause.cause_type, "&str");
          assert_eq!(cause.message, "second old");
          self.system_seen.push("second old");
        },
        | SystemMessage::Suspend => self.system_seen.push("new"),
        | other => panic!("unexpected system message: {other:?}"),
      }
    }
  }

  fn envelope(value: u32) -> Envelope {
    let root = RootActorPath::new(Address::new("fraktor", "mailbox-unwind-test"));
    let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
    Envelope::without_recipient(Message::new(value), actor)
  }

  struct Fixture {
    executor: Arc<ManualExecutor<Fragile>>,
    mailbox: Arc<Mailbox<Fragile>>,
    seen: Arc<Mutex<Vec<u32>>>,
  }

  impl Fixture {
    fn new() -> Self {
      let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
      let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
      let limits = RunLimits::new(Throughput::new(5));
      // The refused route every mailbox now requires: it records the
      // envelope the mailbox turns away (nothing is refused in this fixture,
      // so the list stays empty). Issue #296 makes the route a required
      // argument of `for_actor` (design section 4.1).
      let refused: Arc<Mutex<Vec<message::Envelope>>> = Arc::new(Mutex::new(Vec::new()));
      let mailbox = Arc::new(Mailbox::for_actor(
        queue,
        limits,
        &SpinLockFactory,
        Arc::downgrade(&executor),
        Arc::new(move |envelope: message::Envelope| {
          refused.lock().unwrap().push(envelope);
        }),
      ));
      let seen = Arc::new(Mutex::new(Vec::new()));
      mailbox.put_back_cell(boxed::Box::new(Fragile {
        seen: Arc::clone(&seen),
        system_seen: Vec::new(),
        enqueue_during_failure: false,
      }));
      Self { executor, mailbox, seen }
    }

    fn send(&self, value: u32) {
      assert!(Mailbox::send(&self.mailbox, envelope(value)).is_ok());
    }

    fn take_run(&self) -> MailboxRun<Fragile> {
      match ManualExecutor::pop(&self.executor) {
        | Some((ManualTask::Run(run), None)) => run,
        | _ => panic!("no run waits"),
      }
    }

    fn run_unwinding(&self) {
      let run = self.take_run();
      let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| run.run(&mut (), None)));
      assert!(unwound.is_err(), "the run did not panic");
    }
  }

  // The guard does what the `finally` of Pekko's `Mailbox.run` does: the actor
  // goes back, the bit comes down, and the mailbox is reserved again for the
  // messages left, with the run handed to the dispatcher.
  #[test]
  fn a_panic_in_receive_clears_the_bit_and_hands_the_rest_to_the_dispatcher() {
    let fixture = Fixture::new();
    fixture.send(13);
    fixture.send(14);

    fixture.run_unwinding();

    assert!(fixture.mailbox.has_cell(), "the actor was not put back");
    let run = fixture.take_run();
    assert!(fixture.executor.is_empty());
    assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
    assert_eq!(*fixture.seen.lock().unwrap(), [14]);
  }

  // Without messages left, the bit still comes down: the next send reserves
  // the mailbox again.
  #[test]
  fn a_panic_in_receive_leaves_the_mailbox_free_to_be_reserved() {
    let fixture = Fixture::new();
    fixture.send(13);

    fixture.run_unwinding();

    assert!(fixture.executor.is_empty(), "a run was handed over with nothing to do");
    fixture.send(15);
    let run = fixture.take_run();
    assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
    assert_eq!(*fixture.seen.lock().unwrap(), [15]);
  }

  // A panic while the system queue is being emptied leaves the flag down with
  // a message still queued; the guard raises it again, so the next run does
  // not skip that message (invariant noHiddenSystemMessage).
  #[test]
  fn a_panic_among_system_messages_raises_the_flag_again() {
    let fixture = Fixture::new();
    assert!(Mailbox::system_send(&fixture.mailbox, SystemMessage::Create).is_ok());
    assert!(fixture.mailbox.system_enqueue(SystemMessage::Resume { cause: None }).is_ok());

    fixture.run_unwinding();

    assert!(fixture.mailbox.has_system_messages());
    assert!(fixture.mailbox.status_has_system_flag(), "the flag stayed down with a message queued");
    let run = fixture.take_run();
    assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
    assert!(!fixture.mailbox.has_system_messages(), "the next run skipped the queued message");
  }

  #[test]
  fn issue323_open_unwind_runs_the_old_system_tail_before_a_new_arrival() {
    let fixture = Fixture::new();
    fixture.mailbox.with_cell_mut(|cell| cell.enqueue_during_failure = true).unwrap();
    assert!(Mailbox::system_send(&fixture.mailbox, SystemMessage::Create).is_ok());
    let cause = RestartCause {
      cause_name: "MailboxTail",
      cause_type: "&str",
      message: "second old".into(),
      cause_payload: None,
      actor_path: None,
    };
    for cause in [None, Some(cause)] {
      assert!(Mailbox::system_send(&fixture.mailbox, SystemMessage::Resume { cause }).is_ok());
    }

    fixture.run_unwinding();

    assert!(!fixture.mailbox.is_closed());
    assert!(fixture.mailbox.has_cell());
    assert!(fixture.mailbox.has_system_messages());
    assert!(fixture.mailbox.status_has_system_flag());
    fixture.mailbox.with_cell(|cell| assert_eq!(cell.system_seen, ["attempt"])).unwrap();
    let next = fixture.take_run();
    assert!(fixture.executor.is_empty(), "exactly one run was rescheduled");

    assert!(matches!(next.run(&mut (), None).outcome, RunOutcome::Idle));
    fixture
      .mailbox
      .with_cell(|cell| assert_eq!(cell.system_seen, ["attempt", "first old", "second old", "new"]))
      .unwrap();
    assert!(!fixture.mailbox.has_system_messages());
    assert!(fixture.executor.is_empty());
  }

  // A run of a closed mailbox handles nothing and leaves the actor where it is
  // (design of #234, section 11.11.2, "the start of a run").
  #[test]
  fn a_run_of_a_closed_mailbox_does_not_take_the_actor() {
    let fixture = Fixture::new();
    fixture.send(1);
    let run = fixture.take_run();
    let drain = fixture.mailbox.close();
    assert_eq!(drain.messages.len(), 1);
    assert!(drain.cell.is_some(), "closing a parked mailbox drains its cell");

    let report = run.run(&mut (), None);

    assert!(matches!(report.outcome, RunOutcome::Idle));
    assert_eq!(report.delivered, 0);
    assert!(!fixture.mailbox.has_cell());
    assert!(fixture.seen.lock().unwrap().is_empty());
  }

  // A send reserves the mailbox, a stop closes it and takes the runs that
  // wait, and only then does the send hand its run over: the run of the
  // closed mailbox must not stay behind.
  #[test]
  fn a_run_handed_over_after_the_stop_took_the_runs_is_refused() {
    let fixture = Fixture::new();
    assert!(fixture.mailbox.enqueue(envelope(1)).is_ok());
    let run = Mailbox::try_schedule(&fixture.mailbox).expect("there is work");

    let _ = fixture.mailbox.close();
    assert!(fixture.executor.take_runs_of(&fixture.mailbox).is_empty());
    fixture.executor.submit(ManualTask::Run(run));

    assert!(fixture.executor.is_empty(), "the run of a closed mailbox stayed behind");
  }
}

mod single_system {
  use std::panic;

  use super::*;
  use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask};

  #[derive(Clone, Copy)]
  enum DuringInvoke {
    StayOpen,
    Close,
    UnwindOpen,
    UnwindClosed,
  }

  struct InvocationPanicked;

  struct CellUnderTest(DuringInvoke);

  impl MailboxCell for CellUnderTest {
    type Env<'a> = Vec<&'static str>;

    fn invoke(&mut self, events: &mut Self::Env<'_>, _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
      events.push("normal");
      Next::Continue
    }

    fn system_invoke(&mut self, events: &mut Self::Env<'_>, mailbox: &Mailbox<Self>, message: SystemMessage) {
      match message {
        | SystemMessage::Create => {
          events.push("attempt");
          assert!(!mailbox.has_system_messages());
          assert!(!mailbox.status_has_system_flag());
          assert!(mailbox.system_enqueue(SystemMessage::Suspend).is_ok());
          assert!(mailbox.status_has_system_flag());
          assert!(mailbox.system_enqueue(SystemMessage::Resume { cause: None }).is_ok());
          assert!(!mailbox.reserve(), "the run still owns the reservation");
          if matches!(self.0, DuringInvoke::Close | DuringInvoke::UnwindClosed) {
            let drain = mailbox.close();
            assert_eq!(drain.messages.len(), 1);
            assert!(matches!(drain.system.as_slice(), [SystemMessage::Suspend, SystemMessage::Resume { cause: None }]));
            events.push("close");
            assert!(matches!(mailbox.system_enqueue(SystemMessage::Terminate), Err(SystemMessage::Terminate)));
            events.push("rejected");
            let second_close = mailbox.close();
            assert!(second_close.messages.is_empty() && second_close.system.is_empty() && second_close.cell.is_none());
          }
          if matches!(self.0, DuringInvoke::UnwindOpen | DuringInvoke::UnwindClosed) {
            panic::panic_any(InvocationPanicked);
          }
        },
        | SystemMessage::Suspend => events.push("invoke:suspend"),
        | SystemMessage::Resume { cause: None } => events.push("invoke:resume"),
        | other => panic!("unexpected system message: {other:?}"),
      }
    }

    fn route_closed_system_message(
      &mut self,
      events: &mut Self::Env<'_>,
      _mailbox: &Mailbox<Self>,
      _message: SystemMessage,
    ) {
      events.push("route:tail");
    }
  }

  struct SingleRun {
    executor: Arc<ManualExecutor<CellUnderTest>>,
    mailbox: Arc<Mailbox<CellUnderTest>>,
    events: Vec<&'static str>,
  }

  impl SingleRun {
    fn start(action: DuringInvoke) -> Self {
      let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
      let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
      let limits = RunLimits::new(Throughput::new(5));
      let mailbox = Arc::new(Mailbox::for_actor(
        queue,
        limits,
        &SpinLockFactory,
        Arc::downgrade(&executor),
        Arc::new(|_| panic!("unexpected normal message rejection")),
      ));
      mailbox.put_back_cell(Box::new(CellUnderTest(action)));
      assert!(mailbox.enqueue(envelope(1)).is_ok());
      assert!(Mailbox::system_send(&mailbox, SystemMessage::Create).is_ok());
      Self { executor, mailbox, events: Vec::new() }
    }

    fn run_to_idle(&mut self) {
      let Some((ManualTask::Run(run), None)) = ManualExecutor::pop(&self.executor) else {
        panic!("one run is pending")
      };
      assert!(matches!(run.run(&mut self.events, None).outcome, RunOutcome::Idle));
    }

    fn run_unwinding(&mut self) {
      let Some((ManualTask::Run(run), None)) = ManualExecutor::pop(&self.executor) else {
        panic!("one run is pending")
      };
      let Err(cause) = panic::catch_unwind(panic::AssertUnwindSafe(|| run.run(&mut self.events, None))) else {
        panic!("the run should unwind");
      };
      assert!(cause.is::<InvocationPanicked>(), "the intended panic should leave the run");
    }

    fn assert_drained(&self) {
      assert!(!self.mailbox.has_system_messages());
      assert!(!self.mailbox.has_messages());
      assert!(self.executor.is_empty());
      assert!(Mailbox::try_schedule(&self.mailbox).is_none());
    }
  }

  #[test]
  fn issue533_new_system_messages_during_a_single_invocation_run_before_normal() {
    let mut fixture = SingleRun::start(DuringInvoke::StayOpen);
    fixture.run_to_idle();
    assert_eq!(fixture.events, ["attempt", "invoke:suspend", "invoke:resume", "normal"]);
    assert!(!fixture.mailbox.status_has_system_flag());
    fixture.assert_drained();
  }

  #[test]
  fn issue533_a_single_invocation_closes_with_its_new_arrivals_still_queued() {
    let mut fixture = SingleRun::start(DuringInvoke::Close);
    fixture.run_to_idle();
    assert_eq!(fixture.events, ["attempt", "close", "rejected"]);
    assert!(fixture.mailbox.is_closed());
    assert!(!fixture.mailbox.has_cell());
    fixture.assert_drained();
  }

  #[test]
  fn issue533_open_unwind_after_a_single_invocation_reschedules_only_its_new_arrivals() {
    let mut fixture = SingleRun::start(DuringInvoke::UnwindOpen);
    fixture.run_unwinding();
    assert_eq!(fixture.events, ["attempt"]);
    assert!(!fixture.mailbox.is_closed());
    assert!(fixture.mailbox.has_cell());
    assert!(fixture.mailbox.has_system_messages());
    assert!(fixture.mailbox.status_has_system_flag());
    assert!(Mailbox::try_schedule(&fixture.mailbox).is_none(), "the dispatcher holds the next reservation");

    fixture.run_to_idle();
    assert_eq!(fixture.events, ["attempt", "invoke:suspend", "invoke:resume", "normal"]);
    assert!(!fixture.mailbox.status_has_system_flag());
    fixture.assert_drained();
  }

  #[test]
  fn issue533_closed_unwind_after_a_single_invocation_leaves_no_run_or_tail() {
    let mut fixture = SingleRun::start(DuringInvoke::UnwindClosed);
    fixture.run_unwinding();
    assert_eq!(fixture.events, ["attempt", "close", "rejected"]);
    assert!(fixture.mailbox.is_closed());
    assert!(!fixture.mailbox.has_cell());
    fixture.assert_drained();
  }
}

// Count only within the measured operations on this test thread.
mod single_system_allocation {
  use core::cell::Cell;
  use std::alloc::{GlobalAlloc, Layout, System};
  use std::println;
  use std::thread_local;

  use crate::kernel::dispatch::{
    mailbox::{Mailbox, MailboxCell, Next, RunOutcome},
    message_queue::UnboundedQueue,
    RunLimits, SystemMessage, Throughput,
  };
  use crate::kernel::message::Envelope;
  use crate::kernel::sync::{Arc, SpinLockFactory};

  #[derive(Clone, Copy, Debug, Default)]
  struct Counts {
    alloc: usize,
    zeroed: usize,
    realloc: usize,
    dealloc: usize,
    bytes: usize,
  }

  impl Counts {
    fn add(&mut self, counts: Self) {
      self.alloc += counts.alloc;
      self.zeroed += counts.zeroed;
      self.realloc += counts.realloc;
      self.dealloc += counts.dealloc;
      self.bytes += counts.bytes;
    }
  }

  thread_local! {
    static ACTIVE: Cell<Option<Counts>> = const { Cell::new(None) };
  }

  fn track(update: impl FnOnce(&mut Counts)) {
    let _ = ACTIVE.try_with(|counter| {
      if let Some(mut counts) = counter.get() {
        update(&mut counts);
        counter.set(Some(counts));
      }
    });
  }

  struct CountingSystem;

  // SAFETY: the wrapper forwards pointers and layouts to System unmodified.
  unsafe impl GlobalAlloc for CountingSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      track(|counts| {
        counts.alloc += 1;
        counts.bytes += layout.size();
      });
      unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      track(|counts| {
        counts.zeroed += 1;
        counts.bytes += layout.size();
      });
      unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
      track(|counts| {
        counts.realloc += 1;
        counts.bytes += new_size;
      });
      unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      track(|counts| counts.dealloc += 1);
      unsafe { System.dealloc(ptr, layout) }
    }
  }

  #[global_allocator]
  static ALLOCATOR: CountingSystem = CountingSystem;

  fn measure<T>(operation: impl FnOnce() -> T) -> (T, Counts) {
    ACTIVE.with(|counter| counter.set(Some(Counts::default())));
    let value = operation();
    (value, ACTIVE.with(|counter| counter.take().unwrap()))
  }

  struct SystemOnlyCell;

  #[derive(Default)]
  struct Invocations {
    suspend: usize,
    resume: usize,
  }

  impl MailboxCell for SystemOnlyCell {
    type Env<'a> = Invocations;

    fn invoke(&mut self, _env: &mut Self::Env<'_>, _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
      panic!("only system messages are submitted");
    }

    fn system_invoke(&mut self, env: &mut Self::Env<'_>, mailbox: &Mailbox<Self>, message: SystemMessage) {
      match message {
        | SystemMessage::Suspend => {
          assert!(mailbox.suspend());
          env.suspend += 1;
        },
        | SystemMessage::Resume { cause: None } => {
          assert!(mailbox.resume());
          env.resume += 1;
        },
        | _ => panic!("unexpected system message"),
      }
    }
  }

  #[derive(Default, Debug)]
  struct Phases {
    enqueue: Counts,
    reserve: Counts,
    run: Counts,
  }

  impl Phases {
    fn record(&mut self, mailbox: &Arc<Mailbox<SystemOnlyCell>>, env: &mut Invocations, message: SystemMessage) {
      let (result, counts) = measure(|| mailbox.system_enqueue(message));
      assert!(result.is_ok());
      self.enqueue.add(counts);

      let (run, counts) = measure(|| Mailbox::try_schedule(mailbox));
      self.reserve.add(counts);

      let run = run.expect("exactly one ready message");
      let (result, counts) = measure(|| run.run(env, None));
      assert!(matches!(result.outcome, RunOutcome::Idle));
      self.run.add(counts);
    }
  }

  #[test]
  #[expect(clippy::print_stdout, reason = "phase-by-phase allocation counts diagnose mailbox regressions")]
  fn issue533_warmed_single_message_enqueue_reuses_the_queue_allocation() {
    let (mailbox, setup) = measure(|| {
      let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
      Arc::new(Mailbox::new(SystemOnlyCell, queue, RunLimits::new(Throughput::new(5)), &SpinLockFactory))
    });
    let mut env = Invocations::default();
    let mut first_suspend = Phases::default();
    let mut first_resume = Phases::default();
    first_suspend.record(&mailbox, &mut env, SystemMessage::Suspend);
    first_resume.record(&mailbox, &mut env, SystemMessage::Resume { cause: None });

    let mut warm = Phases::default();
    let mut measured = Phases::default();
    for (pairs, phases) in [(100, &mut warm), (10_000, &mut measured)] {
      for _ in 0..pairs {
        phases.record(&mailbox, &mut env, SystemMessage::Suspend);
        phases.record(&mailbox, &mut env, SystemMessage::Resume { cause: None });
      }
    }
    assert_eq!((env.suspend, env.resume), (10_101, 10_101));

    let mut cell = SystemOnlyCell;
    let ((), empty) = measure(|| {
      for _ in 0..20_000 {
        assert!(Mailbox::try_schedule(&mailbox).is_none());
        mailbox.process_all_system_messages(&mut cell, &mut env);
      }
    });
    assert_eq!((env.suspend, env.resume), (10_101, 10_101));
    println!("system message bytes: {}", core::mem::size_of::<SystemMessage>());
    println!("fixture setup: {setup:?}");
    println!("empty 20000 reserves and drains: {empty:?}");
    println!("cold Suspend: {first_suspend:?}");
    println!("cold Resume: {first_resume:?}");
    println!("warm-up 200 operations: {warm:?}");
    println!("measured 20000 operations: {measured:?}");
    for counts in [measured.enqueue, measured.reserve, measured.run, empty] {
      assert_eq!(counts.zeroed, 0);
      assert_eq!(counts.realloc, 0);
    }
    assert_eq!(empty.alloc, 0);
    assert_eq!(measured.reserve.alloc, 0);
    assert_eq!(measured.run.alloc, 0);
    assert_eq!(measured.enqueue.alloc, 0, "warmed single-message enqueue allocations");
  }
}

mod close_cell_race {
  use std::boxed::Box;
  use std::panic;
  use std::sync::atomic::{AtomicBool, Ordering};
  use std::sync::{Arc as StdArc, Mutex};
  use std::vec::Vec;

  use super::*;
  use crate::kernel::dispatch::{calling_thread::ManualExecutor, message_queue::UnboundedQueue};
  use crate::kernel::sync::SpinLockFactory;
  use fraktor_actor_port::sync::{LockFactory, RawLock};
  use std::thread;

  type HookSlot = StdArc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

  struct HookedLockFactory {
    hooks: Mutex<Vec<HookSlot>>,
  }

  impl HookedLockFactory {
    fn new() -> Self {
      Self { hooks: Mutex::new(Vec::new()) }
    }

    fn arm_last_lock(&self, hook: impl FnOnce() + Send + 'static) {
      let slot = self.hooks.lock().unwrap().last().cloned().expect("at least one lock was created");
      *slot.lock().unwrap() = Some(Box::new(hook));
    }
  }

  struct HookedRawLock {
    inner: Mutex<()>,
    hook: HookSlot,
  }

  // SAFETY: `std::sync::Mutex` enforces mutual exclusion and acquire/release
  // visibility across threads; poisoning is ignored per `RawLock`'s contract.
  unsafe impl RawLock for HookedRawLock {
    fn lock(&self, section: &mut dyn FnMut()) {
      let hook = self.hook.lock().unwrap_or_else(|e| e.into_inner()).take();
      if let Some(hook) = hook {
        hook();
      }
      let _guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
      section();
    }

    fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
      let hook = self.hook.lock().unwrap_or_else(|e| e.into_inner()).take();
      if let Some(hook) = hook {
        hook();
      }
      let _guard = match self.inner.try_lock() {
        | Ok(guard) => guard,
        | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        | Err(TryLockError::WouldBlock) => return false,
      };
      section();
      true
    }
  }

  impl LockFactory for HookedLockFactory {
    fn new_lock(&self) -> Box<dyn RawLock> {
      let hook: HookSlot = StdArc::new(Mutex::new(None));
      self.hooks.lock().unwrap().push(StdArc::clone(&hook));
      Box::new(HookedRawLock { inner: Mutex::new(()), hook })
    }
  }

  struct TrackedCell {
    dropped: StdArc<AtomicBool>,
    on_invoke: Option<Box<dyn FnMut() + Send>>,
  }

  impl Drop for TrackedCell {
    fn drop(&mut self) {
      self.dropped.store(true, Ordering::SeqCst);
    }
  }

  impl MailboxCell for TrackedCell {
    type Env<'a> = ();

    fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
      if let Some(hook) = self.on_invoke.as_mut() {
        hook();
      }
      Next::Continue
    }

    fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
  }

  fn fatal_close_on_other_thread(mailbox: &Arc<Mailbox<TrackedCell>>) {
    let target = Arc::clone(mailbox);
    thread::spawn(move || {
      let drained = target.close();
      let cell = target.acquire_cell_for_run();
      drop(cell);
      drop(drained);
    })
    .join()
    .expect("closer thread must not panic");
  }

  #[test]
  fn concurrent_close_before_cell_acquire_does_not_panic() {
    let factory = StdArc::new(HookedLockFactory::new());
    let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let mailbox = Arc::new(Mailbox::for_actor(
      queue,
      RunLimits::new(Throughput::new(5)),
      factory.as_ref(),
      Arc::downgrade(&executor),
      Arc::new(|_| {}),
    ));
    let dropped = StdArc::new(AtomicBool::new(false));
    mailbox.put_back_cell(Box::new(TrackedCell { dropped: StdArc::clone(&dropped), on_invoke: None }));
    assert!(mailbox.enqueue(envelope(1)).is_ok());
    let run = Mailbox::try_schedule(&mailbox).expect("work is queued");

    let target = Arc::clone(&mailbox);
    factory.arm_last_lock(move || {
      fatal_close_on_other_thread(&target);
    });

    let report = run.run(&mut (), None);
    assert!(matches!(report.outcome, RunOutcome::Idle));
    assert_eq!(report.delivered, 0);
    assert!(mailbox.is_closed());
    assert!(!mailbox.has_cell());
    assert!(dropped.load(Ordering::SeqCst), "the cell must be dropped when closed");
  }

  #[test]
  fn concurrent_close_before_cell_return_does_not_reinsert_cell() {
    let factory = StdArc::new(HookedLockFactory::new());
    let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let mailbox = Arc::new(Mailbox::for_actor(
      queue,
      RunLimits::new(Throughput::new(5)),
      factory.as_ref(),
      Arc::downgrade(&executor),
      Arc::new(|_| {}),
    ));
    let dropped = StdArc::new(AtomicBool::new(false));
    let factory_for_invoke = StdArc::clone(&factory);
    let mailbox_for_invoke = Arc::clone(&mailbox);
    mailbox.put_back_cell(Box::new(TrackedCell {
      dropped: StdArc::clone(&dropped),
      on_invoke: Some(Box::new(move || {
        let target = Arc::clone(&mailbox_for_invoke);
        factory_for_invoke.arm_last_lock(move || {
          fatal_close_on_other_thread(&target);
        });
      })),
    }));
    assert!(mailbox.enqueue(envelope(1)).is_ok());
    let run = Mailbox::try_schedule(&mailbox).expect("work is queued");

    let report = run.run(&mut (), None);
    assert!(matches!(report.outcome, RunOutcome::Idle));
    assert_eq!(report.delivered, 1);
    assert!(mailbox.is_closed());
    assert!(!mailbox.has_cell(), "a closed mailbox must never accept a returned cell");
    assert!(dropped.load(Ordering::SeqCst), "the returned cell must be dropped outside the lock");
  }

  #[test]
  fn reservation_tracker_distinguishes_schedule_clone_from_again_move_and_drop() {
    use crate::kernel::dispatch::mailbox::ReservationTracker;

    let tracker = Arc::new(ReservationTracker::new());
    let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let mailbox = Arc::new(
      Mailbox::for_actor(
        queue,
        RunLimits::new(Throughput::new(1)),
        &SpinLockFactory,
        Arc::downgrade(&executor),
        Arc::new(|_| {}),
      )
      .with_reservations(Arc::clone(&tracker)),
    );
    let dropped = StdArc::new(AtomicBool::new(false));
    mailbox.put_back_cell(Box::new(TrackedCell { dropped, on_invoke: None }));
    assert!(mailbox.enqueue(envelope(1)).is_ok());
    assert!(mailbox.enqueue(envelope(2)).is_ok());

    assert_eq!(tracker.active_count(), 0);
    let run = Mailbox::try_schedule(&mailbox).expect("work is queued");
    assert_eq!(tracker.active_count(), 1, "try_schedule acquires one reservation");
    assert!(Mailbox::try_schedule(&mailbox).is_none());
    assert_eq!(tracker.active_count(), 1, "a failed try_schedule must not leak a reservation");

    let report = run.run(&mut (), None);
    let RunOutcome::Again(again) = report.outcome else {
      panic!("second message must keep the reservation via Again move");
    };
    assert_eq!(report.delivered, 1);
    assert_eq!(tracker.active_count(), 1, "Again moves the existing reservation without changing the count");

    let final_report = again.run(&mut (), None);
    assert!(matches!(final_report.outcome, RunOutcome::Idle));
    assert_eq!(final_report.delivered, 1);
    assert_eq!(tracker.active_count(), 0, "Idle drops the reservation and returns count to zero");
  }
}

mod std_locks {
  use crate::kernel::tests::dilated;
  use std::vec;
  // D1's second condition: the mailbox takes its shape from the std lock too.
  // Four senders and a pool of two threads; every message is handled once, and
  // no two runs of the mailbox overlap (invariant I1).
  #[test]
  fn a_mailbox_on_std_locks_handles_every_message_from_many_senders_once() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;
    use std::time::Instant;

    use crate::kernel::actor::actor_path::ActorPath;
    use crate::kernel::actor::actor_path::RootActorPath;
    use crate::kernel::actor::actor_ref::next_actor_ref;
    use crate::kernel::dispatch::mailbox::Mailbox;
    use crate::kernel::dispatch::mailbox::MailboxCell;
    use crate::kernel::dispatch::mailbox::MailboxRun;
    use crate::kernel::dispatch::mailbox::Next;
    use crate::kernel::dispatch::mailbox::RunOutcome;
    use crate::kernel::dispatch::message_queue::UnboundedQueue;
    use crate::kernel::dispatch::RunLimits;
    use crate::kernel::dispatch::SystemMessage;
    use crate::kernel::dispatch::Throughput;
    use crate::kernel::executor::NoOpBoundary;
    use crate::kernel::message::Envelope;
    use crate::kernel::message::Message;
    use crate::kernel::tests::StdLockFactory;
    use fraktor_actor_kernel_domain::actor::Address;

    struct Counter {
      seen: Arc<Mutex<vec::Vec<u32>>>,
      running: Arc<AtomicBool>,
    }

    impl MailboxCell for Counter {
      type Env<'a> = ();

      fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
        assert!(!self.running.swap(true, Ordering::SeqCst), "two runs of one mailbox overlap");
        self.seen.lock().unwrap().push(*envelope.message().downcast_ref::<u32>().unwrap());
        self.running.store(false, Ordering::SeqCst);
        Next::Continue
      }

      fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
    }

    const SENDERS: u32 = 4;
    const EACH: u32 = 500;
    let seen = Arc::new(Mutex::new(vec::Vec::new()));
    let cell = Counter { seen: Arc::clone(&seen), running: Arc::new(AtomicBool::new(false)) };
    let queue = Arc::new(UnboundedQueue::new(&StdLockFactory));
    let mailbox = Arc::new(Mailbox::new(cell, queue, RunLimits::new(Throughput::new(5)), &StdLockFactory));
    let deadline = Instant::now() + dilated(Duration::from_secs(30));
    let (submit, submitted) = mpsc::channel::<MailboxRun<Counter>>();
    let submitted = Arc::new(Mutex::new(submitted));

    let pool: vec::Vec<_> = (0..2)
      .map(|_| {
        let (submitted, again, seen) = (Arc::clone(&submitted), submit.clone(), Arc::clone(&seen));
        thread::spawn(move || loop {
          let next = {
            let submitted = submitted.lock().unwrap();
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
              return;
            }
            submitted.recv_timeout(remaining.min(dilated(Duration::from_millis(10))))
          };
          match next {
            | Ok(run) => {
              if let RunOutcome::Again(run) = run.run(&mut (), None).outcome {
                again.send(run).unwrap();
              }
            },
            | Err(_) if seen.lock().unwrap().len() == (SENDERS * EACH) as usize => return,
            | Err(_) => {},
          }
        })
      })
      .collect();
    let senders: vec::Vec<_> = (0..SENDERS)
      .map(|sender| {
        let (mailbox, submit) = (Arc::clone(&mailbox), submit.clone());
        thread::spawn(move || {
          let root = RootActorPath::new(Address::new("fraktor", "std-lock-test"));
          let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
          for index in 0..EACH {
            let envelope = Envelope::new(actor.clone(), Message::new(sender * EACH + index), actor.clone());
            assert!(mailbox.enqueue(envelope).is_ok());
            if let Some(run) = Mailbox::try_schedule(&mailbox) {
              submit.send(run).unwrap();
            }
          }
        })
      })
      .collect();
    for sender in senders {
      sender.join().expect("a sender");
    }
    for worker in pool {
      worker.join().expect("a pool thread");
    }

    let mut seen = seen.lock().unwrap().clone();
    let expected = (0..SENDERS * EACH).collect::<vec::Vec<_>>();
    assert_eq!(seen.len(), expected.len(), "received message count");
    seen.sort_unstable();
    assert_eq!(seen, expected);
  }
}
