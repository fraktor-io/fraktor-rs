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

// The failure and the stop of a guardian itself (#335).
//
// These cases are not ported from a Pekko test file and are not counted in
// the ledger. They check the behaviour that design
// docs/design/issue-234-multithread-executor.md section 11.13.21 traces in
// Pekko v2.0.0 and hands to the test writer as T1b, T4, T5, T6, T8 (its first
// half), T11, T13 and T14. The ports of `ActorSystemSpec` (T1 to T3) are in
// `actor_system_spec.rs`; the cases that need the `/user` strategy setting
// are in `guardian_supervisor_strategy_test.rs`.
//
// - A `Kill` makes the guardian fail (`ActorCell.scala:594`). The failure of
//   `/user` or `/system` goes to the root guardian, whose strategy logs
//   "guardian failed, shutting down system" from `LocalActorRefProvider`
//   and stops the failed guardian (`ActorRefProvider.scala:525-529`), and
//   `logFailure` then logs the cause with the guardian's path as the
//   source (`actor/FaultHandling.scala:381-383`, `:416-418`). The failure of
//   the root goes to the bubble walker, which logs "guardian {} failed,
//   shutting down!" with `Actor[<root path>]` (`ActorRefProvider.scala:485-488`,
//   `ActorRef.scala:186-188`). Every actor stops then, but the walker ignores the
//   end of the root, so the termination never completes (`:462-468`, `:483-490`).
// - A `PoisonPill` stops the guardian without an event (`ActorCell.scala:595`).
// - When `/user` stops, it stops every top-level actor the ordinary way, so
//   `post_stop` runs from the deepest actor up, and the system ends after the
//   last top-level actor has stopped (`dungeon/FaultHandling.scala:180-212`,
//   `ActorRefProvider.scala:346-352`, `:620-627`).
// - A guardian that is going down is suspended, so a later message to it is
//   neither a failure nor a stop: it goes to dead letters when the guardian
//   closes (`Mailbox.scala:354-369`). The root is not suspended while `/user`
//   is going down (`dungeon/FaultHandling.scala:188`, `:203`, `:218`).
// - A top-level actor cannot be started while `/user` is going down
//   (`dungeon/Children.scala:313-314`).
//
// Every system is built on a `ChannelBoundary`, which supplies the standard
// failure catcher, so a panic is a failure the executor decides, and records
// the `Error` events it publishes.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use core::any::Any;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationException;
use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_kernel::kernel::actor::error::InvalidActorNameException;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
#[cfg(feature = "test-support")]
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

const SYSTEM_NAME: &str = "Stop";

const ROOT_FAILED: &str = "guardian Actor[fraktor://Stop/] failed, shutting down!";
const GUARDIAN_FAILED: &str = "guardian failed, shutting down system";
const PROVIDER_SOURCE: &str = "LocalActorRefProvider";
const KILLED_CAUSE: &str = "ActorKilledException";

type Log = Arc<Mutex<Vec<String>>>;

/// One `Error` event: the cause's name, the log source and the message.
type ErrorEvent = (String, String, String);

fn error(cause: &str, source: &str, message: &str) -> ErrorEvent {
  (cause.to_string(), source.to_string(), message.to_string())
}

/// The two events of a failed `/user` or `/system` guardian.
fn guardian_failed(guardian: &str) -> [ErrorEvent; 2] {
  [
    error(KILLED_CAUSE, PROVIDER_SOURCE, GUARDIAN_FAILED),
    error(KILLED_CAUSE, &format!("fraktor://{SYSTEM_NAME}/{guardian}"), "Kill"),
  ]
}

/// The event of a failed root guardian.
fn root_failed() -> ErrorEvent {
  error(KILLED_CAUSE, PROVIDER_SOURCE, ROOT_FAILED)
}

/// Records the `Error` events the executor publishes to the event sink.
#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<ErrorEvent>>,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().unwrap().push((
        event.cause_name().unwrap_or("").to_string(),
        event.log_source().to_string(),
        event.message().expect("the event carries a message").to_string(),
      ));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// An actor that records its stop and fails on "die". With a child name it
/// starts that child when it starts.
struct Member {
  name: &'static str,
  child: Option<&'static str>,
  log: Log,
}

impl Actor for Member {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"die"), "hello");
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(child) = self.child {
      context.actor_of(member(child, None, &self.log), child).expect("the child is started");
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_stop", self.name));
    Ok(())
  }
}

fn member(name: &'static str, child: Option<&'static str>, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Member { name, child, log: Arc::clone(&log) })
}

struct World {
  system: ActorSystem,
  sink: Arc<ErrorSink>,
  log: Log,
}

impl World {
  /// The system of every case, with the failure catcher that its
  /// `ChannelBoundary` supplies.
  fn new() -> Self {
    Self::of(ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Self::setup()))
  }

  /// The same with `guardian` as `/user`.
  fn under(guardian: Props) -> Self {
    Self::of(ActorSystem::with_guardian(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Self::setup(), guardian))
  }

  fn setup() -> ActorSystemSetup {
    ActorSystemSetup::empty().with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off)).with_setup(
      LoggersSetup::defaults()
        .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    )
  }

  fn of(system: ActorSystem) -> Self {
    let sink = Arc::new(ErrorSink::default());
    system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
    Self { system, sink, log: Arc::new(Mutex::new(Vec::new())) }
  }

  /// Starts the top-level actor `a` with its child `b` and lets both start.
  fn with_a_and_b() -> Self {
    let mut world = Self::new();
    world.system.actor_of_named(member("a", Some("b"), &world.log), "a").expect("a is started");
    world.system.run_until_idle();
    world
  }

  /// Starts the top-level actor `a`, with no child, and lets it start.
  fn with_a() -> Self {
    let mut world = Self::new();
    world.system.actor_of_named(member("a", None, &world.log), "a").expect("a is started");
    world.system.run_until_idle();
    world
  }

  fn with_stopping_user_guardian() -> Self {
    let mut world = Self::with_a_and_b();
    let child = world.system.resolve_actor_ref(&Self::path(&["user", "a"]));
    // An actor under `/system` stays unsuspended while `/user` fails, so
    // interleaving ordinary messages on it lets `run_one` stop right after
    // `/user` enters its terminating state and before `a` handles `Terminate`.
    let pause = world.system.system_actor_of(Props::empty(), "pause").expect("pause starts");
    world.system.run_until_idle();
    world.tell_guardian(&["user"], Kill);
    assert!(world.system.run_one(), "expected /user to handle Kill");
    pause.tell("p", world.system.dead_letters());
    assert!(world.system.run_one(), "expected / to handle Failed and pause");
    pause.tell("p", world.system.dead_letters());
    assert!(world.system.run_one(), "expected /user to handle Terminate and pause");
    assert!(!world.system.is_actor_terminated(&child), "the top-level actor stopped before the spawn attempt");
    assert!(!world.system.is_terminated(), "the system ended before the spawn attempt");
    world
  }

  fn path(elements: &[&str]) -> ActorPath {
    let mut path = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("the root path parses");
    for element in elements {
      path = path.with_child(element);
    }
    path
  }

  /// Sends `message` to the guardian at `elements` (`[]` for the root),
  /// from dead letters, as a tell without a sender does.
  fn tell_guardian<M: Any + Send + Sync>(&self, elements: &[&str], message: M) {
    let selection = self.system.actor_selection(&Self::path(elements));
    selection.tell(message, self.system.dead_letters());
  }

  fn user_guardian(&self) -> ActorRef {
    self.system.resolve_actor_ref(&Self::path(&["user"]))
  }

  fn system_guardian(&self) -> ActorRef {
    self.system.resolve_actor_ref(&Self::path(&["system"]))
  }

  fn root_guardian(&self) -> ActorRef {
    self.system.resolve_actor_ref(&Self::path(&[]))
  }

  fn errors(&self) -> Vec<ErrorEvent> {
    self.sink.errors.lock().unwrap().clone()
  }

  fn log(&self) -> Vec<String> {
    self.log.lock().unwrap().clone()
  }
}

// T1b: the events of a `Kill` to `/user`, in order. This is the design's
// check, not a port: the original `EventFilter[ActorKilledException]()` does
// not count the events (`TestEventListener.scala:107-110`, `:199`).
#[test]
fn a_kill_to_the_user_guardian_publishes_the_two_errors_of_a_failed_guardian() {
  let mut world = World::new();
  world.tell_guardian(&["user"], Kill);
  world.system.run_until_idle();

  assert_eq!(world.errors(), guardian_failed("user"), "the failure of /user is not logged as Pekko logs it");
  assert!(world.system.is_terminated(), "the system did not end after /user failed");
}

// T4: a `PoisonPill` to `/user` stops it without an event, and the top-level
// actors stop from the deepest one up before the system ends.
#[test]
fn a_poison_pill_to_the_user_guardian_stops_every_actor_and_ends_the_system() {
  let mut world = World::with_a_and_b();
  world.tell_guardian(&["user"], PoisonPill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /user was stopped");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "a stopped guardian publishes no error");
}

// T5 (1): a `Kill` to the root guardian is logged once, by the bubble walker.
#[test]
fn a_kill_to_the_root_guardian_is_logged_by_the_bubble_walker_and_stops_every_actor() {
  let mut world = World::with_a();
  world.tell_guardian(&[], Kill);
  world.system.run_until_idle();

  assert_eq!(world.log(), ["a:post_stop"]);
  assert_eq!(world.errors(), [root_failed()]);
  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
}

// T5 (2): a `Kill` to `/system` is decided by the root guardian's strategy.
#[test]
fn a_kill_to_the_system_guardian_is_logged_as_a_failed_guardian_and_ends_the_system() {
  let mut world = World::with_a();
  world.tell_guardian(&["system"], Kill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /system failed");
  assert_eq!(world.log(), ["a:post_stop"]);
  assert_eq!(world.errors(), guardian_failed("system"));
}

// T5 (3): a `PoisonPill` to the root guardian stops it without an event.
#[test]
fn a_poison_pill_to_the_root_guardian_ends_the_system_without_an_error() {
  let mut world = World::with_a();
  world.tell_guardian(&[], PoisonPill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after the root guardian was stopped");
  assert_eq!(world.log(), ["a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new());
}

// T5 (4): a `PoisonPill` to `/system` stops it without an event.
#[test]
fn a_poison_pill_to_the_system_guardian_ends_the_system_without_an_error() {
  let mut world = World::with_a();
  world.tell_guardian(&["system"], PoisonPill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /system was stopped");
  assert_eq!(world.log(), ["a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new());
}

// T6: while `/user` is going down, a top-level actor is refused. The `Kill`
// alone is delivered, and the system is checked to be still running before
// the creation, so the refusal comes from `/user` going down and not from a
// system that has already ended.
#[test]
fn a_top_level_actor_is_refused_while_the_user_guardian_is_going_down() {
  let mut world = World::with_stopping_user_guardian();

  let refused = world.system.try_actor_of(member("late", None, &world.log), Some("late"));
  match refused {
    | Ok(late) => panic!("{} was started while /user was going down", late.path()),
    | Err(error) => {
      assert_eq!(error, ActorCreationError::IllegalState(IllegalStateException::terminating()));
      assert!(error.is::<IllegalStateException>());
      assert!(!error.is::<InvalidActorNameException>());
      assert!(!error.is::<ConfigurationException>());
      assert_eq!(error.to_string(), "cannot create children while terminating or terminated");
    },
  }

  world.system.run_until_idle();
  assert!(world.system.is_terminated(), "the system did not end after /user stopped");
}

#[test]
fn a_weak_system_child_is_refused_while_the_user_guardian_is_going_down() {
  let mut world = World::with_stopping_user_guardian();
  let error = world
    .system
    .downgrade()
    .try_spawn_child(&world.user_guardian(), Props::empty(), Some("late"), SupervisorStrategy::default_strategy())
    .expect_err("the weak system started a child while /user was going down");
  assert_eq!(error, ActorCreationError::IllegalState(IllegalStateException::terminating()));

  world.system.run_until_idle();
  assert!(world.system.is_terminated(), "the system did not end after /user stopped");
}

#[cfg(feature = "test-support")]
#[test]
fn a_test_actor_is_refused_while_the_user_guardian_is_going_down() {
  let mut world = World::with_stopping_user_guardian();
  let error = world
    .system
    .downgrade()
    .try_spawn_test_actor(None, Props::empty(), None, ActorHandle::new())
    .expect_err("a test actor started while /user was going down");
  assert_eq!(error, ActorCreationError::IllegalState(IllegalStateException::terminating()));

  world.system.run_until_idle();
  assert!(world.system.is_terminated(), "the system did not end after /user stopped");
}

// T8 (first half, a guard): a child started under `/user` with a strategy
// that stops it is stopped by that strategy alone (rule 3 (d) of design
// 11.13.4); the other top-level actors and the system are left running.
// This case passes before #335 and must keep passing.
#[test]
fn a_child_of_the_user_guardian_started_with_a_stopping_strategy_is_stopped_alone() {
  let mut world = World::with_a();
  let guardian = world.user_guardian();
  let x = world.system.downgrade().spawn_child(
    &guardian,
    member("x", None, &world.log),
    Some("x"),
    SupervisorStrategy::stopping_strategy(),
  );
  world.system.run_until_idle();

  x.tell("die", world.system.dead_letters());
  world.system.run_until_idle();

  assert!(world.system.is_actor_terminated(&x), "x was not stopped by the strategy it was started with");
  assert_eq!(world.log(), ["x:post_stop"]);
  assert!(!world.system.is_terminated(), "the system ended after a child of /user was stopped");
}

// T11 (1): a second `Kill` to `/user` while it is going down is neither a
// second failure nor a second stop, and goes to dead letters as a `DeadLetter`
// (`Actor.scala:61`). Each message is delivered by its own `run_one`, and the
// second arrives before the top-level actors have stopped (design 11.13.21,
// decision 6).
#[test]
fn a_second_kill_to_the_user_guardian_going_down_publishes_no_more_errors() {
  let mut world = World::with_a_and_b();
  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let dead_recorded = Arc::clone(&dead_letters);
  let dead_listener = world.system.function_ref("dead-letter-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<DeadLetter>() {
      dead_recorded.lock().unwrap().push(event.clone());
    }
  });
  world.system.event_stream().subscribe(Some(dead_listener), EventClass::of::<DeadLetter>());

  let suppressed: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let suppressed_recorded = Arc::clone(&suppressed);
  let suppressed_listener = world.system.function_ref("suppressed-kill-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      suppressed_recorded.lock().unwrap().push(event.clone());
    }
  });
  world.system.event_stream().subscribe(Some(suppressed_listener), EventClass::of::<SuppressedDeadLetter>());

  world.tell_guardian(&["user"], Kill);
  assert!(world.system.run_one(), "the first Kill was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the second Kill");
  world.tell_guardian(&["user"], Kill);
  assert!(world.system.run_one(), "the second message was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");
  world.system.run_until_idle();

  assert_eq!(world.errors(), guardian_failed("user"), "the errors are not those of one failure of /user");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert!(world.system.is_terminated(), "the system did not end after /user stopped");

  let dead_letters = dead_letters.lock().unwrap();
  let kills: Vec<&DeadLetter> =
    dead_letters.iter().filter(|event| event.message().downcast_ref::<Kill>() == Some(&Kill)).collect();
  assert_eq!(
    kills.len(),
    1,
    "the second Kill did not publish as DeadLetter once ({} dead letters)",
    dead_letters.len()
  );
  assert_eq!(kills[0].recipient().path(), World::path(&["user"]));

  let suppressed = suppressed.lock().unwrap();
  let suppressed_kills: Vec<&SuppressedDeadLetter> =
    suppressed.iter().filter(|event| event.message().downcast_ref::<Kill>() == Some(&Kill)).collect();
  assert!(
    suppressed_kills.is_empty(),
    "the second Kill must not publish as SuppressedDeadLetter ({} suppressed)",
    suppressed_kills.len()
  );
}

// T11 (2): a `PoisonPill` to `/user` while it is going down goes to dead
// letters as a `SuppressedDeadLetter` (`Actor.scala:47`), complementing T11 (1)
// which verifies that a second `Kill` goes to dead letters as a `DeadLetter`
// (`Actor.scala:61`).
#[test]
fn a_poison_pill_to_the_user_guardian_going_down_goes_to_dead_letters() {
  let mut world = World::with_a_and_b();
  let suppressed: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&suppressed);
  let listener = world.system.function_ref("suppressed-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      recorded.lock().unwrap().push(event.clone());
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());

  world.tell_guardian(&["user"], Kill);
  assert!(world.system.run_one(), "the Kill was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the PoisonPill");
  world.tell_guardian(&["user"], PoisonPill);
  assert!(world.system.run_one(), "the second message was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");
  world.system.run_until_idle();

  assert_eq!(world.errors(), guardian_failed("user"), "the errors are not those of one failure of /user");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert!(world.system.is_terminated(), "the system did not end after /user stopped");
  let suppressed = suppressed.lock().unwrap();
  let pills: Vec<&SuppressedDeadLetter> =
    suppressed.iter().filter(|event| event.message().downcast_ref::<PoisonPill>() == Some(&PoisonPill)).collect();
  assert_eq!(
    pills.len(),
    1,
    "the PoisonPill did not go to dead letters once ({} suppressed dead letters)",
    suppressed.len()
  );
  // Pekko's mailbox clean-up hands the message to dead letters
  // (`Mailbox.scala:354-369`, `Mailboxes.scala:69-71`
  // `onDeadLetterMailboxEnqueue`), and dead letters publishes a suppressed
  // message as `SuppressedDeadLetter(msg, sender, this)`, naming itself as
  // the recipient (`ActorRef.scala:711`, `:681`, `:694-695`).
  assert_eq!(pills[0].recipient().path(), world.system.dead_letters().path());
}

// T13: a child of `/user` started without a name is a top-level actor that
// `/user` stops before the system ends.
#[test]
fn a_kill_to_the_user_guardian_stops_its_unnamed_child() {
  let mut world = World::new();
  let guardian = world.user_guardian();
  let e = world.system.downgrade().spawn_child(
    &guardian,
    member("e", None, &world.log),
    None,
    SupervisorStrategy::default_strategy(),
  );
  world.system.run_until_idle();

  world.tell_guardian(&["user"], Kill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /user failed");
  assert_eq!(world.log(), ["e:post_stop"]);
  assert!(world.system.is_actor_terminated(&e));
}

// T14 (1): a second `Kill` to the root guardian going down is not logged.
#[test]
fn a_second_kill_to_the_root_guardian_going_down_is_not_logged() {
  let mut world = World::with_a_and_b();
  world.tell_guardian(&[], Kill);
  assert!(world.system.run_one(), "the first Kill was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the second Kill");
  world.tell_guardian(&[], Kill);
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");
  world.system.run_until_idle();

  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
  assert_eq!(world.errors(), [root_failed()], "the errors are not those of one failure of the root guardian");
}

// T14 (2): a second `Kill` to `/system` going down is not logged.
#[test]
fn a_second_kill_to_the_system_guardian_going_down_is_not_logged() {
  let mut world = World::with_a_and_b();
  world.tell_guardian(&["system"], Kill);
  assert!(world.system.run_one(), "the first Kill was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the second Kill");
  world.tell_guardian(&["system"], Kill);
  assert!(world.system.run_one(), "the second message was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /system failed");
  assert_eq!(world.errors(), guardian_failed("system"), "the errors are not those of one failure of /system");
}

// T14 (3): the root guardian is not suspended while `/user` is going down,
// so a `Kill` to it is logged by the bubble walker after the two events of
// `/user`.
#[test]
fn a_kill_to_the_root_guardian_while_the_user_guardian_is_going_down_is_logged() {
  let mut world = World::with_a_and_b();
  world.tell_guardian(&["user"], Kill);
  assert!(world.system.run_one(), "the Kill to /user was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the Kill to the root guardian");
  world.tell_guardian(&[], Kill);
  assert!(world.system.run_one(), "the Kill to the root guardian was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");
  world.system.run_until_idle();

  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
  let [first, second] = guardian_failed("user");
  assert_eq!(world.errors(), [first, second, root_failed()]);
}

const SYSTEM_FIRST_ORDER: [&str; 6] = [
  "post_stop:system_kept",
  "terminated:system",
  "post_stop:kept",
  "post_stop:worker",
  "terminated:user",
  "terminated:root",
];

const USER_FIRST_ORDER: [&str; 6] = [
  "post_stop:kept",
  "post_stop:worker",
  "terminated:user",
  "post_stop:system_kept",
  "terminated:system",
  "terminated:root",
];

struct OrderedMember {
  name: &'static str,
  child: Option<&'static str>,
  log: Log,
}

impl Actor for OrderedMember {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(child) = self.child {
      context.actor_of(ordered_member(child, None, &self.log), child).expect("the child is started");
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("post_stop:{}", self.name));
    Ok(())
  }
}

fn ordered_member(name: &'static str, child: Option<&'static str>, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || OrderedMember { name, child, log: Arc::clone(&log) })
}

fn guardians_with_labels(system: &ActorSystem) -> Vec<(ActorRef, &'static str)> {
  let root = system.dead_letters().path().parent();
  vec![
    (system.resolve_actor_ref(&root.with_child("user")), "user"),
    (system.resolve_actor_ref(&root.with_child("system")), "system"),
    (system.resolve_actor_ref(&root), "root"),
  ]
}

fn watch_guardians_from_outside(system: &mut ActorSystem, log: &Log) -> ActorSystem {
  let guardians = guardians_with_labels(system);
  let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
  let recorded = Arc::clone(log);
  let labels = guardians.clone();
  let watcher = outside.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let label = labels.iter().find(|(target, _)| target == terminated.target()).map_or("unknown", |(_, label)| label);
      recorded.lock().unwrap().push(format!("terminated:{label}"));
    }
  });
  for (guardian, _) in &guardians {
    system.watch(&watcher, guardian);
  }
  outside
}

fn start_system_branch(world: &mut World) {
  world
    .system
    .system_actor_of(ordered_member("system_kept", None, &world.log), "system_kept")
    .expect("the system branch child is started");
}

fn world_with_both_branches() -> (World, ActorSystem) {
  let mut world = World::new();
  world.system.actor_of_named(ordered_member("worker", Some("kept"), &world.log), "worker").expect("worker is started");
  start_system_branch(&mut world);
  world.system.run_until_idle();
  assert!(world.log().is_empty());
  let outside = watch_guardians_from_outside(&mut world.system, &world.log);
  (world, outside)
}

fn world_with_system_branch_only() -> (World, ActorSystem) {
  let mut world = World::new();
  start_system_branch(&mut world);
  world.system.run_until_idle();
  assert!(world.log().is_empty());
  let outside = watch_guardians_from_outside(&mut world.system, &world.log);
  (world, outside)
}

#[test]
fn a_kill_to_the_system_guardian_stops_the_system_branch_before_the_user_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&["system"], Kill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /system failed");
  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert_eq!(world.errors(), guardian_failed("system"));
}

#[test]
fn a_poison_pill_to_the_system_guardian_stops_the_system_branch_before_the_user_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&["system"], PoisonPill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /system was stopped");
  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert!(world.errors().is_empty(), "a stopped /system guardian publishes no error");
}

#[test]
fn a_kill_to_the_root_guardian_stops_the_system_branch_before_the_user_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&[], Kill);
  world.system.run_until_idle();

  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert_eq!(world.errors(), [root_failed()]);
}

#[test]
fn a_poison_pill_to_the_root_guardian_stops_the_system_branch_before_the_user_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&[], PoisonPill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after the root guardian was stopped");
  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert!(world.errors().is_empty(), "a stopped root guardian publishes no error");
}

// `/` watches `/system` and stops with it (`ActorRefProvider.scala:327`, `:625`), and
// asks the actors below `/user` to stop only then. Once `/` has begun stopping it is
// suspended (`dungeon/FaultHandling.scala:200-203`), so a `Kill` to it is no failure.
// It ends in the dead letters (`dispatch/Mailbox.scala:354-369`).
#[test]
fn a_kill_to_the_root_guardian_after_the_end_of_the_system_guardian_is_a_dead_letter() {
  let (mut world, mut outside) = world_with_both_branches();
  let outcome = world.system.when_terminated();
  let root = world.root_guardian();
  let letters = record_dead_letters_for(&world.system, &mut outside, &root);

  world.tell_guardian(&["system"], PoisonPill);
  // Step until `/system` has terminated and `/` has handled `Terminated(/system)`
  // and entered its stopping/suspended state while `/user`'s children remain alive.
  while !world.log().iter().any(|entry| entry == "terminated:system") {
    assert!(world.system.run_one(), "expected step before /system terminated");
  }
  assert!(!outcome.is_completed(), "/user branch is still stopping");
  root.tell(Kill, root.no_sender());
  world.system.run_until_idle();

  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new());
  assert_eq!(*letters.lock().unwrap(), [Message::new(Kill).display_text()]);
  assert!(outcome.is_completed(), "the root guardian did not fail");
}

#[test]
fn a_kill_to_the_user_guardian_stops_the_user_branch_before_the_system_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&["user"], Kill);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /user failed");
  assert_eq!(world.log(), USER_FIRST_ORDER);
  assert_eq!(world.errors(), guardian_failed("user"));
}

#[test]
fn explicit_terminate_after_root_kill_keeps_the_system_branch_before_the_user_branch() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&[], Kill);
  assert!(world.system.run_one(), "the Kill to the root guardian was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before explicit terminate");
  world.system.terminate_and_run();

  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
  assert_eq!(world.log(), SYSTEM_FIRST_ORDER);
  assert_eq!(world.errors(), [root_failed()]);
}

#[test]
fn a_kill_to_the_root_guardian_with_empty_user_branch_waits_for_the_system_branch() {
  let (mut world, _outside) = world_with_system_branch_only();
  world.tell_guardian(&[], Kill);
  assert!(world.system.run_one(), "the Kill to the root guardian was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the /system branch stopped");
  world.system.run_until_idle();

  assert!(!world.system.is_terminated(), "a failure of the root guardian completes nothing");
  // `/` stops both `/system` and `/user` at once (`dungeon/FaultHandling.scala:188`),
  // so the empty `/user` branch finishes before `/system`'s child, and `/` finishes last.
  assert_eq!(world.log(), ["terminated:user", "post_stop:system_kept", "terminated:system", "terminated:root"]);
  assert_eq!(world.errors(), [root_failed()]);
}

#[test]
fn a_kill_to_the_system_guardian_after_user_kill_keeps_the_user_branch_first() {
  let (mut world, _outside) = world_with_both_branches();
  world.tell_guardian(&["user"], Kill);
  assert!(world.system.run_one(), "the Kill to /user was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the Kill to /system");
  world.tell_guardian(&["system"], Kill);
  assert!(world.system.run_one(), "the Kill to /system was not delivered");
  assert!(!world.system.is_terminated(), "the system ended before the /user branch stopped");
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after /user and /system failed");
  let log = world.log();
  let pos = |entry: &str| log.iter().position(|e| e == entry).unwrap_or_else(|| panic!("missing {entry} in {log:?}"));
  assert!(pos("post_stop:kept") < pos("post_stop:worker"));
  assert!(pos("post_stop:worker") < pos("terminated:user"));
  assert!(pos("post_stop:system_kept") < pos("terminated:system"));
  assert_eq!(log.last().map(String::as_str), Some("terminated:root"));
  let [user_first, user_second] = guardian_failed("user");
  let [system_first, system_second] = guardian_failed("system");
  assert_eq!(world.errors(), [user_first, user_second, system_first, system_second]);
}

/// An actor that calls `context.stop` on any `ActorRef` message it receives
/// and records its `post_stop`.
struct GuardianStopper {
  name: &'static str,
  log: Log,
}

impl Actor for GuardianStopper {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<ActorRef>() {
      context.stop(target);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_stop", self.name));
    Ok(())
  }
}

fn guardian_stopper(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || GuardianStopper { name, log: Arc::clone(&log) })
}

// #476 (1): `ActorSystem.stop` on `/user` with no children ends the system
// without publishing an error. Without a pool the caller has to drive the end
// (#2543).
#[test]
fn stop_user_guardian_with_no_children_ends_the_system_without_error() {
  let mut world = World::new();
  let user = world.user_guardian();
  let end = world.system.when_terminated();
  world.system.stop(&user);
  assert!(!end.is_completed(), "the stop drove the end itself");
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
}

// #476 (2): `ActorSystem.stop` on `/user` stops top-level actors bottom-up
// before ending the system without error.
#[test]
fn stop_user_guardian_stops_children_bottom_up_and_ends_the_system() {
  let mut world = World::with_a_and_b();
  let user = world.user_guardian();
  world.system.stop(&user);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
}

// #476 (3): `ActorSystem.stop` on `/user` stops an unnamed top-level child and
// ends the system.
#[test]
fn stop_user_guardian_stops_unnamed_top_level_child_and_ends_the_system() {
  let mut world = World::new();
  let user = world.user_guardian();
  let child = world.system.downgrade().spawn_child(
    &user,
    member("e", None, &world.log),
    None,
    SupervisorStrategy::default_strategy(),
  );
  world.system.run_until_idle();

  world.system.stop(&user);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
  assert_eq!(world.log(), ["e:post_stop"]);
  assert!(world.system.is_actor_terminated(&child));
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
}

// #476 (4): while `/user` is going down after `ActorSystem.stop`, starting a
// new top-level actor is refused with the terminating message once `/user` has
// handled `Terminate` (`dungeon/Children.scala:313-314`).
#[test]
fn stop_user_guardian_refuses_new_top_level_actor_while_going_down() {
  let mut world = World::with_a_and_b();
  let user = world.user_guardian();
  world.system.stop(&user);
  assert!(world.system.run_one(), "/user handles Terminate while children remain");
  assert!(!world.system.is_terminated(), "the system ended before the top-level actors stopped");

  let refused = world.system.try_actor_of(member("late", None, &world.log), Some("late"));
  match refused {
    | Ok(late) => panic!("{} was started while /user was going down", late.path()),
    | Err(error) => assert_eq!(error.to_string(), "cannot create children while terminating or terminated"),
  }

  world.system.run_until_idle();
  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
}

// #476 (5): calling `ActorSystem.stop` on `/user` twice while going down and
// once after termination is idempotent and publishes no error or DeadLetter.
#[test]
fn stop_user_guardian_twice_and_after_termination_is_idempotent() {
  let mut world = World::with_a_and_b();
  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&dead_letters);
  let listener = world.system.function_ref("dead-letter-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<DeadLetter>() {
      recorded.lock().unwrap().push(event.clone());
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let user = world.user_guardian();
  world.system.stop(&user);
  assert!(!world.system.is_terminated(), "the system ended before the second stop");
  world.system.stop(&user);
  world.system.run_until_idle();
  world.system.stop(&user);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
  assert!(dead_letters.lock().unwrap().is_empty(), "stopping /user must not publish ordinary DeadLetter");
}

// #476 (6): `context.stop(&user_guardian)` from inside a child actor stops
// actors bottom-up and ends the system without error.
#[test]
fn context_stop_on_user_guardian_from_child_ends_the_system() {
  let mut world = World::new();
  let a = world.system.actor_of_named(member("a", None, &world.log), "a").expect("a is started");
  let b = world.system.downgrade().spawn_child(
    &a,
    guardian_stopper("b", &world.log),
    Some("b"),
    SupervisorStrategy::default_strategy(),
  );
  world.system.run_until_idle();

  let user = world.user_guardian();
  b.tell(user, world.system.dead_letters());
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after context.stop(/user)");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user via context.stop publishes no error");
}

// #476 (7): `WeakActorSystem.stop` on `/user` stops children bottom-up and
// ends the system without error.
#[test]
fn weak_actor_system_stop_on_user_guardian_ends_the_system() {
  let mut world = World::with_a_and_b();
  let user = world.user_guardian();
  world.system.downgrade().stop(&user);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after WeakActorSystem.stop(/user)");
  assert_eq!(world.log(), ["b:post_stop", "a:post_stop"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
}

// #476 (8): `ActorSystem.stop` on `/system` and `/` each end the system
// without error.
#[test]
fn stop_system_guardian_and_root_guardian_end_the_system_without_error() {
  let mut system_world = World::with_a();
  let system_guardian = system_world.system_guardian();
  system_world.system.stop(&system_guardian);
  system_world.system.run_until_idle();

  assert!(system_world.system.is_terminated(), "the system did not end after ActorSystem.stop(/system)");
  assert_eq!(system_world.log(), ["a:post_stop"]);
  assert_eq!(system_world.errors(), Vec::<ErrorEvent>::new(), "stopping /system publishes no error");

  let mut root_world = World::with_a();
  let root_guardian = root_world.root_guardian();
  root_world.system.stop(&root_guardian);
  root_world.system.run_until_idle();

  assert!(root_world.system.is_terminated(), "the system did not end after ActorSystem.stop(/)");
  assert_eq!(root_world.log(), ["a:post_stop"]);
  assert_eq!(root_world.errors(), Vec::<ErrorEvent>::new(), "stopping / publishes no error");
}

/// Has an actor of `outside`, which does not end with `system`, write down each dead
/// letter of `system`.
fn record_dead_letters(system: &ActorSystem, outside: &mut ActorSystem) -> Log {
  let letters = Log::default();
  let recorded = Arc::clone(&letters);
  let listener = outside.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      recorded.lock().unwrap().push(letter.message().display_text());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  letters
}

fn record_dead_letters_for(system: &ActorSystem, outside: &mut ActorSystem, recipient: &ActorRef) -> Log {
  let letters = Log::default();
  let recorded = Arc::clone(&letters);
  let expected = recipient.clone();
  let listener = outside.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if letter.recipient() == &expected {
        recorded.lock().unwrap().push(letter.message().display_text());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  letters
}

/// Passes the failure of its child `leaf` on.
struct Escalating;

impl Actor for Escalating {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Escalate)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(member("leaf", None, &Log::default()), "leaf").expect("the leaf is started");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts a system that has an [`Escalating`] actor.
type Start = fn() -> World;

// Pekko suspends a guardian that stops (`dungeon/FaultHandling.scala:200-203`), and
// a suspended guardian keeps a failure aside (`ActorCell.scala:501-519`) until its end
// discards it (`dungeon/FaultHandling.scala:274`, `ActorCell.scala:741-742`). So nobody
// decides about a failure that comes after the stop, and neither an event nor a dead
// letter tells of it.
#[test]
fn a_failure_that_comes_after_the_stop_of_the_guardian_is_not_reported() {
  let below_user: Start = || {
    let mut world = World::new();
    world.system.actor_of_named(Props::new(|| Escalating), "service").unwrap();
    world
  };
  let below_system: Start = || {
    let mut world = World::new();
    world.system.system_actor_of(Props::new(|| Escalating), "service").unwrap();
    world
  };
  let as_user: Start = || World::under(Props::new(|| Escalating));
  let cases: [(&[&str], &[&str], Start); 3] = [
    (&["user"], &["user", "service", "leaf"], below_user),
    (&["system"], &["system", "service", "leaf"], below_system),
    (&[], &["user", "leaf"], as_user),
  ];
  for (guardian, leaf, start) in cases {
    let mut world = start();
    let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
    let letters = record_dead_letters(&world.system, &mut outside);
    world.system.dead_letters().tell("control", world.system.dead_letters());
    world.system.run_until_idle();

    world.system.resolve_actor_ref(&World::path(leaf)).tell("die", world.system.dead_letters());
    assert!(world.system.run_one(), "the leaf fails, and its parent has not heard of it");
    world.system.stop(&world.system.resolve_actor_ref(&World::path(guardian)));
    world.system.run_until_idle();

    let when = format!("{leaf:?} fails before {guardian:?} stops");
    assert!(world.system.is_terminated(), "the system did not end: {when}");
    assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "{when}");
    assert_eq!(*letters.lock().unwrap(), ["control"], "{when}");
  }
}

/// What ends a system.
type End = fn(&mut World);

/// Registers a function while it stops, and writes down the answer.
struct LateFunction(Log);

impl Actor for LateFunction {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let system = context.system();
    let register = || system.function_ref("late", |_: Option<&ActorRef>, _: Message| {}).path().to_string();
    let answer = catch_unwind(AssertUnwindSafe(register)).unwrap_or_else(|cause| *cause.downcast().unwrap());
    self.0.lock().unwrap().push(answer);
    Ok(())
  }
}

// #2656: Pekko's `systemActorOf` throws once `/system` stops
// (`ActorSystem.scala:941-942`, `dungeon/Children.scala:313-314`), whatever has
// stopped it. A function that came then was stopped by nobody, and the system
// waited for it.
#[test]
fn a_function_is_refused_while_the_system_guardian_is_going_down() {
  let ends: [(&str, End); 5] = [
    ("Kill to /system", |world| world.tell_guardian(&["system"], Kill)),
    ("PoisonPill to /system", |world| world.tell_guardian(&["system"], PoisonPill)),
    ("Kill to /", |world| world.tell_guardian(&[], Kill)),
    ("PoisonPill to /", |world| world.tell_guardian(&[], PoisonPill)),
    ("terminate", |world| drop(world.system.terminate())),
  ];
  for (way, end) in ends {
    let mut world = World::new();
    let log = Arc::clone(&world.log);
    world.system.system_actor_of(Props::new(move || LateFunction(Arc::clone(&log))), "service").unwrap();
    world.system.run_until_idle();
    let _outside = watch_guardians_from_outside(&mut world.system, &world.log);

    end(&mut world);
    world.system.run_until_idle();

    let (stops, answers): (Vec<_>, Vec<_>) =
      world.log().into_iter().partition(|entry| entry.starts_with("terminated:"));
    assert_eq!(answers, ["cannot create children while terminating or terminated"], "{way}");
    assert_eq!(stops.last().map(String::as_str), Some("terminated:root"), "the system waits: {way}");
  }
}

// #476 (9): a watcher observing a child and `/user` receives
// `Terminated(child)` before `Terminated(/user)`.
#[test]
fn stop_user_guardian_notifies_watchers_after_children() {
  let mut world = World::new();
  let child = world.system.actor_of_named(member("child", None, &world.log), "child").expect("child is started");
  let user = world.user_guardian();
  let log = Arc::clone(&world.log);
  let child_ref = child.clone();
  let user_ref = user.clone();
  let observer = world.system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if *terminated.target() == child_ref {
        log.lock().unwrap().push("terminated:child".to_string());
      } else if *terminated.target() == user_ref {
        log.lock().unwrap().push("terminated:user".to_string());
      }
    }
  });
  world.system.watch(&observer, &user);
  world.system.watch(&observer, &child);
  world.system.run_until_idle();

  world.system.stop(&user);
  world.system.run_until_idle();

  assert!(world.system.is_terminated(), "the system did not end after ActorSystem.stop(/user)");
  assert_eq!(world.log(), ["child:post_stop", "terminated:child", "terminated:user"]);
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new(), "stopping /user publishes no error");
}

// #476 (10, boundary guard): passing another system's `/user` handle to
// `ActorSystem.stop` does not stop this system.
#[test]
fn stop_with_another_systems_user_guardian_does_not_stop_this_system() {
  let mut world = World::with_a();
  let other = World::new();
  let other_user = other.user_guardian();

  world.system.stop(&other_user);
  world.system.run_until_idle();

  assert!(!world.system.is_terminated(), "stopping another system's /user must not end this system");
  assert!(world.log().is_empty(), "actors in this system must remain running");
  assert_eq!(world.errors(), Vec::<ErrorEvent>::new());
}

// #2687: a user-supplied `/user` guardian is supervised by `/` with
// `rootGuardianStrategy`, which logs "guardian failed, shutting down system"
// from `LocalActorRefProvider` before `logFailure` logs the guardian's own
// failure (`ActorRefProvider.scala:525-529`, `actor/FaultHandling.scala:404-427`).
#[test]
fn custom_user_guardian_kill_and_failure_publish_both_events_in_pekko_order() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut killed = World::under(member("user", None, &log));
  killed.system.run_until_idle();
  killed.tell_guardian(&["user"], Kill);
  killed.system.run_until_idle();

  assert!(killed.system.is_terminated());
  assert_eq!(killed.errors(), guardian_failed("user"));

  let log = Arc::new(Mutex::new(Vec::new()));
  let mut failed = World::under(member("user", None, &log));
  failed.system.run_until_idle();
  failed.tell_guardian(&["user"], "die");
  failed.system.run_until_idle();

  assert!(failed.system.is_terminated());
  let errors = failed.errors();
  assert_eq!(errors.len(), 2, "expected both provider notice and guardian failure: {errors:?}");
  assert_eq!(errors[0].1, PROVIDER_SOURCE);
  assert_eq!(errors[0].2, GUARDIAN_FAILED);
  assert_eq!(errors[1].1, format!("fraktor://{SYSTEM_NAME}/user"));
  assert_eq!(errors[1].2, "hello");
  assert_eq!(errors[0].0, errors[1].0, "both events must carry the same cause name");
}

// #2687: once `/` has failed or started stopping, a subsequent failure of the
// user-supplied `/user` guardian publishes no additional error event.
#[test]
fn custom_user_guardian_failure_after_root_stop_or_failure_publishes_no_event() {
  struct StopRootThenFail;

  impl Actor for StopRootThenFail {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"stop-root-and-die") {
        let root = context.system().resolve_actor_ref(&World::path(&[]));
        context.system().stop(&root);
        panic!("hello");
      }
      Ok(())
    }
  }

  let mut stopped = World::under(Props::new(|| StopRootThenFail));
  stopped.system.run_until_idle();
  stopped.tell_guardian(&["user"], "stop-root-and-die");
  stopped.system.run_until_idle();
  assert!(stopped.system.is_terminated());
  assert_eq!(
    stopped.errors(),
    Vec::<ErrorEvent>::new(),
    "user guardian failure after root stop must not publish events"
  );

  let log = Arc::new(Mutex::new(Vec::new()));
  let mut failed = World::under(member("user", None, &log));
  failed.system.run_until_idle();
  failed.tell_guardian(&[], Kill);
  assert!(failed.system.run_one(), "Kill to / runs before /user fails");
  failed.tell_guardian(&["user"], Kill);
  failed.system.run_until_idle();
  assert_eq!(
    failed.errors(),
    vec![root_failed()],
    "user guardian failure after root failure must not publish guardian events"
  );
}
