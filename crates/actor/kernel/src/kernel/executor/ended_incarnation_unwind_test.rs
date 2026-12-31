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

//! What an incarnation leaves behind when nobody catches its panics (#3871): each value of its
//! timers, its stash and the failures of its children goes, and the caller gets the first panic.
//!
//! Every value panics as it is dropped. Two such panics in one unwind abort the test binary. The
//! failure of a failed restart holds several such values at once, and so does an error that was
//! raised around another one (#3907).

use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::fatal_end_test::{executor_with, CALLING_THREAD};
use super::*;
use crate::kernel::actor::supervision::FailureCause;

const HOOK_PANIC: &str = "the last hook panics (expected)";
const DROP_PANIC: &str = "the drop of a value panics (expected)";
/// The delay of a timer that never fires.
const NEVER: Duration = Duration::from_secs(3600);

/// A value of the user, which counts its drops.
#[derive(Debug)]
struct Frail(Arc<AtomicUsize>);

impl Drop for Frail {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("{DROP_PANIC}");
  }
}

impl fmt::Display for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a frail value")
  }
}

/// Which values of an error and its cause are [`Frail`]. The others drop without a panic.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Panicking {
  Both,
  /// The cause alone.
  Cause,
  /// The cause of the oldest error alone.
  OldestCause,
}

const PANICKING: [Panicking; 3] = [Panicking::Both, Panicking::Cause, Panicking::OldestCause];

struct StartTimers;

/// Starts two timers when it is told to. Its last hook does so too, and panics, once it is armed.
struct Keeper {
  dropped: Arc<AtomicUsize>,
  hook_panics: Arc<Mutex<bool>>,
}

impl Keeper {
  fn start_timers(&self, context: &mut ActorContext<'_>) {
    for key in ["first", "second"] {
      let message = Message::new(Frail(Arc::clone(&self.dropped)));
      context.timers().start_single_timer(key, message, NEVER).expect("the scheduler takes the timer");
    }
  }

  fn run_last_hook(&self, context: &mut ActorContext<'_>) {
    if *self.hook_panics.lock().unwrap() {
      self.start_timers(context);
      panic!("{HOOK_PANIC}");
    }
  }
}

impl Actor for Keeper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.run_last_hook(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StartTimers>() {
      self.start_timers(context);
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.run_last_hook(context);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.run_last_hook(context);
    Ok(())
  }
}

/// A system without a catcher, and the recipe of a [`Keeper`] on the thread of its caller.
struct Fixture {
  executor: Arc<Executor>,
  dropped: Arc<AtomicUsize>,
  hook_panics: Arc<Mutex<bool>>,
  panicking: Panicking,
}

impl Fixture {
  fn new() -> Self {
    Self::with(Panicking::Both)
  }

  fn with(panicking: Panicking) -> Self {
    let strategy = SupervisorStrategy::default_strategy();
    let executor = executor_with("UncaughtDrops", None, Arc::new(StdLockFactory), strategy);
    Self { executor, dropped: Arc::default(), hook_panics: Arc::default(), panicking }
  }

  fn recipe(&self) -> Props {
    let (dropped, hook_panics) = (Arc::clone(&self.dropped), Arc::clone(&self.hook_panics));
    let keeper = move || Keeper { dropped: Arc::clone(&dropped), hook_panics: Arc::clone(&hook_panics) };
    Props::new(keeper).with_dispatcher(CALLING_THREAD)
  }

  /// Starts an actor with two values in its stash, and two recorded failures of children.
  fn keeper(&self) -> ActorRef {
    let actor = self.executor.try_spawn_user(self.recipe(), Some("keeper")).unwrap();
    let mailbox = self.executor.mailbox_of(&actor).unwrap();
    let kept = mailbox.with_cell_mut(|cell| {
      for (number, name) in [(1, "first"), (2, "second")] {
        let message = Message::new(Frail(Arc::clone(&self.dropped)));
        cell.local.stash.push((number, Envelope::without_recipient(message, actor.no_sender())));
        let child = self.executor.try_spawn_user(Props::empty(), Some(name)).unwrap();
        let failure = FailureCause::from_actor_error(ActorError::custom(Frail(Arc::clone(&self.dropped))));
        assert!(cell.local.record_child_failure(child, failure).is_none(), "{name} has failed once");
      }
    });
    assert!(kept.is_some(), "the actor rests in its mailbox");
    actor
  }

  /// Returns an error that was raised around another one. It holds two values, unless one of them
  /// does not panic.
  fn error(&self) -> ActorError {
    self.outer_error().with_cause(ActorError::custom(self.frail()))
  }

  /// Returns such an error that failed behind another one.
  fn later_error(&self) -> ActorError {
    match self.panicking {
      | Panicking::OldestCause => ActorError::message("a cause").with_cause(ActorError::message("its cause")),
      | Panicking::Both | Panicking::Cause => self.error(),
    }
  }

  fn outer_error(&self) -> ActorError {
    match self.panicking {
      | Panicking::Both => ActorError::custom(self.frail()),
      | Panicking::Cause | Panicking::OldestCause => ActorError::message("a cause"),
    }
  }

  fn frail(&self) -> Frail {
    Frail(Arc::clone(&self.dropped))
  }

  /// Returns the cause of a second restart that failed. It holds two errors.
  fn cause(&self) -> RestartCause {
    RestartCause::of(&self.failure_behind(RestartCause::new(self.error()), self.executor.dead_letters()))
  }

  /// Returns the failure of the restart behind [`cause`](Self::cause). It holds three errors.
  fn failure(&self, child: ActorRef) -> Failure {
    self.failure_behind(self.cause(), child)
  }

  /// Returns the failure of a restart of `child` for `cause`.
  fn failure_behind(&self, cause: RestartCause, child: ActorRef) -> Failure {
    let restart = Box::new((child.path(), cause));
    let failed = Failure::new(child, self.later_error());
    let causes = DropBoth::new(failed.cause_payload().cloned(), Some(restart));
    Failure { kind: FailureKind::PostRestart, cause_name: POST_RESTART_CAUSE, causes, ..failed }
  }

  /// Starts an actor that keeps the failure of a child as its failed message.
  fn supervisor(&self) -> ActorRef {
    let actor = self.executor.try_spawn_user(self.recipe(), Some("supervisor")).unwrap();
    let message = Message::new(self.failure(actor.no_sender()));
    let failed = FailedMessage { is_child_failure: true, ..FailedMessage::new(actor.no_sender(), message, 1) };
    self.with_cell(&actor, |cell| cell.set_failed_message(Some(failed)));
    actor
  }

  fn with_cell(&self, actor: &ActorRef, change: impl FnOnce(&mut ActorCell)) {
    let mailbox = self.executor.mailbox_of(actor).unwrap();
    assert!(mailbox.with_cell_mut(change).is_some(), "the actor rests in its mailbox");
  }

  /// Restarts `actor` for two errors, and expects both to go by themselves.
  fn expect_restart_to_drop_both_errors(&self, actor: &ActorRef) {
    let mailbox = self.executor.mailbox_of(actor).unwrap();
    let cause = self.cause();
    let shared = self.executor.shared_arc();

    let restart = || self.with_cell(actor, |cell| shared.fault_recreate(cell, &mailbox, cause));
    assert_eq!(panic_of(restart), DROP_PANIC);

    assert_eq!(self.dropped(), 4, "both errors go, and the ones below them");
  }

  fn dropped(&self) -> usize {
    self.dropped.load(Ordering::SeqCst)
  }
}

/// Returns the text of the panic that leaves `body`.
fn panic_of(body: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(body)).expect_err("the actor runs on the thread of the caller");
  payload.downcast_ref::<String>().expect("a formatted text").clone()
}

fn restart(executor: &Executor, actor: &ActorRef) {
  executor.send_system(actor, SystemMessage::Suspend);
  executor.send_system(actor, SystemMessage::Recreate { cause: RestartCause::new(ActorError::message("restart")) });
}

#[test]
fn an_uncaught_drop_at_a_stop_takes_no_other_value_along() {
  let fixture = Fixture::new();
  let actor = fixture.keeper();
  actor.tell(StartTimers, actor.no_sender());

  assert_eq!(panic_of(|| fixture.executor.stop(&actor)), DROP_PANIC);

  assert_eq!(fixture.dropped(), 6, "two timers, two stashed messages and two failures go");
  assert!(!fixture.executor.is_live(&actor), "the stop has gone on to its end");
}

#[test]
fn a_post_stop_that_unwinds_leaves_nothing_behind() {
  let fixture = Fixture::new();
  let actor = fixture.keeper();
  *fixture.hook_panics.lock().unwrap() = true;

  assert_eq!(panic_of(|| fixture.executor.stop(&actor)), HOOK_PANIC);

  assert_eq!(fixture.dropped(), 6, "two timers of the hook, two stashed messages and two failures go");
  assert!(!fixture.executor.is_live(&actor), "the stop has gone on to its end");
}

#[test]
fn a_pre_restart_that_unwinds_takes_what_it_was_lent_along() {
  let fixture = Fixture::new();
  let actor = fixture.keeper();
  *fixture.hook_panics.lock().unwrap() = true;

  assert_eq!(panic_of(|| restart(&fixture.executor, &actor)), HOOK_PANIC);

  assert_eq!(fixture.dropped(), 6, "two timers of the hook, two stashed messages and two failures go");
  assert!(!fixture.executor.is_terminated(), "the system stays open");
}

#[test]
fn a_pre_start_that_unwinds_takes_its_timers_along() {
  let fixture = Fixture::new();
  *fixture.hook_panics.lock().unwrap() = true;

  assert_eq!(panic_of(|| drop(fixture.executor.try_spawn_user(fixture.recipe(), Some("keeper")))), HOOK_PANIC);

  assert_eq!(fixture.dropped(), 2, "the timers of the hook go");
}

/// A forced end drops the cells without a stop, and nobody is left to report to.
#[test]
fn a_forced_end_drops_each_value_by_itself() {
  let fixture = Fixture::new();
  let actor = fixture.keeper();
  actor.tell(StartTimers, actor.no_sender());

  fixture.executor.shared_arc().force_release();

  assert_eq!(fixture.dropped(), 6, "two timers, two stashed messages and two failures go");
  assert!(!fixture.executor.is_live(&actor), "the actor has ended");
}

/// The message that failed an actor goes with its cell. That of the next cell panics behind it.
#[test]
fn a_forced_end_drops_the_failed_message_of_each_actor_by_itself() {
  let fixture = Fixture::new();
  let actors = ["first", "second"].map(|name| {
    let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some(name)).unwrap();
    let mailbox = fixture.executor.mailbox_of(&actor).unwrap();
    let message = Message::new(Frail(Arc::clone(&fixture.dropped)));
    let failed = FailedMessage::new(actor.no_sender(), message, 1);
    assert!(mailbox.with_cell_mut(|cell| cell.set_failed_message(Some(failed))).is_some(), "{name} rests");
    actor
  });

  fixture.executor.shared_arc().force_release();

  assert_eq!(fixture.dropped(), 2, "each message goes, and no panic leaves the end");
  assert!(actors.iter().all(|actor| !fixture.executor.is_live(actor)), "the actors have ended");
}

/// The messages that an actor is done with go with its cell, each by itself.
#[test]
fn a_forced_end_drops_the_discarded_messages_of_each_actor_by_itself() {
  let fixture = Fixture::new();
  for name in ["first", "second"] {
    let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some(name)).unwrap();
    let mailbox = fixture.executor.mailbox_of(&actor).unwrap();
    for _ in 0..2 {
      let message = Message::new(Frail(Arc::clone(&fixture.dropped)));
      assert!(mailbox.with_cell_mut(|cell| cell.local.discarded.push(message)).is_some(), "{name} rests");
    }
  }

  fixture.executor.shared_arc().force_release();

  assert_eq!(fixture.dropped(), 4, "each message goes, and no panic leaves the end");
}

#[test]
fn an_uncaught_drop_at_a_stop_takes_no_other_error_of_a_failure_along() {
  let fixture = Fixture::new();
  let actor = fixture.supervisor();

  assert_eq!(panic_of(|| fixture.executor.stop(&actor)), DROP_PANIC);

  assert_eq!(fixture.dropped(), 6, "the errors of all restarts go, and the ones below them");
  assert!(!fixture.executor.is_live(&actor), "the stop has gone on to its end");
}

#[test]
fn an_uncaught_drop_at_a_restart_takes_no_other_error_of_a_failure_along() {
  let fixture = Fixture::new();
  let actor = fixture.supervisor();

  assert_eq!(panic_of(|| restart(&fixture.executor, &actor)), DROP_PANIC);

  assert_eq!(fixture.dropped(), 6, "the errors of all restarts go, and the ones below them");
}

/// Nobody is left to report to, whichever way the cell holds the errors.
#[test]
fn a_forced_end_drops_each_error_of_a_failure_by_itself() {
  let fixture = Fixture::new();
  let actor = fixture.supervisor();
  let child = actor.no_sender();
  let set_aside = [
    SystemMessage::failed(Box::new(fixture.failure(child.clone()))),
    SystemMessage::Recreate { cause: fixture.cause() },
    SystemMessage::Resume { cause: Some(fixture.cause()) },
  ];
  let recorded = SharedTables::restart_reason(&child, &fixture.cause());
  fixture.with_cell(&actor, |cell| {
    set_aside.into_iter().for_each(|message| cell.push_system_stash(message));
    assert!(cell.local.record_child_failure(child, recorded).is_none(), "the child has failed once");
  });

  fixture.executor.shared_arc().force_release();

  assert_eq!(fixture.dropped(), 24, "the failed message, three system messages and the recorded failure go");
}

/// A stop takes the place of a restart that waits for the children, and forgets what it was for.
#[test]
fn an_uncaught_drop_of_a_displaced_restart_takes_no_other_error_along() {
  let fixture = Fixture::new();
  fixture.executor.try_spawn_user(Props::empty(), Some("child")).unwrap();
  let shared = fixture.executor.shared_arc();
  let parent = shared.user_guardian().clone();
  shared.stop_children_and_wait(&parent, WaitReason::Recreation(fixture.cause()));
  assert_eq!(fixture.dropped(), 0, "the restart waits for the child");

  let stop = || {
    shared.stop_children_and_wait(&parent, WaitReason::Termination);
  };
  assert_eq!(panic_of(stop), DROP_PANIC);

  assert_eq!(fixture.dropped(), 4, "both errors go, and the ones below them");
}

#[test]
fn an_uncaught_drop_behind_a_restart_takes_no_other_error_along() {
  let fixture = Fixture::new();
  let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some("restarted")).unwrap();
  fixture.executor.mailbox_of(&actor).unwrap().suspend();

  fixture.expect_restart_to_drop_both_errors(&actor);
}

#[test]
fn an_uncaught_drop_at_a_restart_without_an_instance_takes_no_other_error_along() {
  let fixture = Fixture::new();
  let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some("uncreated")).unwrap();
  fixture.with_cell(&actor, |cell| drop(cell.take_termination_values()));

  fixture.expect_restart_to_drop_both_errors(&actor);
}

#[test]
fn an_uncaught_drop_at_a_restart_that_nobody_suspended_takes_no_other_error_along() {
  let fixture = Fixture::new();
  let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some("unsuspended")).unwrap();

  fixture.expect_restart_to_drop_both_errors(&actor);
}

#[test]
fn an_uncaught_drop_at_a_restart_behind_a_stop_takes_no_other_error_along() {
  let fixture = Fixture::new();
  let actor = fixture.executor.try_spawn_user(fixture.recipe(), Some("stopping")).unwrap();
  drop(actor.children_hub().unwrap().begin_stop_children(WaitReason::Termination));
  assert!(fixture.executor.shared_arc().is_waiting(&actor), "the stop waits for the children");

  fixture.expect_restart_to_drop_both_errors(&actor);
}

/// The last child goes without its parent, which then waits for nothing any more.
#[test]
fn an_uncaught_drop_of_a_wait_that_has_ended_takes_no_other_error_along() {
  let fixture = Fixture::new();
  let child = fixture.executor.try_spawn_user(Props::empty(), Some("child")).unwrap();
  let shared = fixture.executor.shared_arc();
  let parent = shared.user_guardian().clone();
  shared.stop_children_and_wait(&parent, WaitReason::Recreation(fixture.cause()));

  assert_eq!(panic_of(|| shared.child_ended_under(&parent, &child)), DROP_PANIC);

  assert_eq!(fixture.dropped(), 4, "both errors go, and the ones below them");
}

/// An owner of several errors, the number of values that each [`Panicking`] gives it, and how it is
/// made.
type Owner = (&'static str, [usize; 3], fn(&Fixture, ActorRef) -> Box<dyn Any>);

/// Drops each of `owners` as a whole, and expects that all of its values go. Returns the ones whose
/// drop let a panic out, which is always the one of a value.
fn panicking_owners<const N: usize>(owners: [Owner; N]) -> Vec<(&'static str, Panicking)> {
  let mut panicked = Vec::new();
  for (owner, values, make) in owners {
    for (panicking, values) in PANICKING.into_iter().zip(values) {
      let fixture = Fixture::with(panicking);
      let value = make(&fixture, fixture.executor.dead_letters());
      let before = fixture.dropped();

      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
        let text = payload.downcast_ref::<String>().map(String::as_str);
        assert_eq!(text, Some(DROP_PANIC), "{owner}, {panicking:?}");
        panicked.push((owner, panicking));
      }

      assert_eq!(fixture.dropped() - before, values, "{owner} takes all of its errors along, {panicking:?}");
    }
  }
  panicked
}

/// Whoever lets go of an error of its own as a whole gets the first panic, whichever value it comes
/// from. The values that no panic tells of go all the same.
#[test]
fn an_owner_of_several_errors_passes_the_first_panic_on() {
  let panicked = panicking_owners([
    ("an error", [2, 1, 1], |fixture, _| Box::new(fixture.error())),
    ("a panic", [2, 1, 1], |fixture, _| {
      let payload: Box<dyn Any + Send> = match fixture.panicking {
        | Panicking::Both => Box::new(fixture.frail()),
        | Panicking::Cause | Panicking::OldestCause => Box::new("a cause"),
      };
      Box::new(ActorError::from_panic_payload(payload).with_cause(ActorError::custom(fixture.frail())))
    }),
  ]);

  let each = |owner| PANICKING.map(|panicking| (owner, panicking));
  assert_eq!(panicked, [each("an error"), each("a panic")].concat(), "each owner passes the first panic on");
}

/// The value of a failure is shared with the event and the supervisor, and nobody knows who drops it
/// last (#3992). Each of its errors goes, and no panic leaves the drop.
#[test]
fn an_owner_of_a_shared_failure_keeps_every_panic_inside() {
  let panicked = panicking_owners([
    ("the value of a failure", [2, 1, 1], |fixture, _| Box::new(ErrorCause::from_actor_error(fixture.error()))),
    ("the cause of a decider", [2, 1, 1], |fixture, _| Box::new(FailureCause::from_actor_error(fixture.error()))),
    ("the reason of a restart", [4, 2, 1], |fixture, child| {
      Box::new(SharedTables::restart_reason(&child, &fixture.cause()))
    }),
    ("the cause of a restart", [4, 2, 1], |fixture, _| Box::new(fixture.cause())),
    ("a failure", [6, 3, 1], |fixture, child| Box::new(fixture.failure(child))),
    ("the cause of a failure", [6, 3, 1], |fixture, child| {
      Box::new(SharedTables::failure_cause(&fixture.failure(child)))
    }),
    ("a dead letter", [6, 3, 1], |fixture, child| {
      Box::new(Message::with_display(SystemMessage::failed(Box::new(fixture.failure(child)))))
    }),
  ]);

  assert_eq!(panicked, [], "no owner passes a panic on");
}

/// A logger that holds an event last knows nothing of the errors in it (#3944).
#[test]
fn an_event_of_several_errors_keeps_every_panic_inside() {
  for (panicking, values) in [(Panicking::Both, 8), (Panicking::Cause, 4), (Panicking::OldestCause, 1)] {
    let fixture = Fixture::with(panicking);
    let nested = Some(SharedTables::failure_cause(&fixture.failure(fixture.executor.dead_letters())));
    let event = Error::new(String::from("source"), ACTOR_LOG_CLASS, "a failure");
    let value = ErrorCause::from_actor_error(fixture.later_error());
    let event = event.with_captured_cause(value).with_nested_cause(nested);
    let before = fixture.dropped();

    drop(event);

    assert_eq!(fixture.dropped() - before, values, "the event takes all of its errors along, {panicking:?}");
  }
}

/// A listener of the log may still hold the event of a failure when its supervisor is done.
#[test]
fn a_failure_that_somebody_else_holds_goes_without_its_errors() {
  let fixture = Fixture::new();
  let failure = fixture.failure(fixture.executor.dead_letters());
  let shared = failure.clone();

  drop(Leftover::of_failure(failure));

  assert_eq!(fixture.dropped(), 0, "the other holder still reads them");
  drop(Leftover::of_failure(shared));
  assert_eq!(fixture.dropped(), 6, "the last holder drops each of them");
}
