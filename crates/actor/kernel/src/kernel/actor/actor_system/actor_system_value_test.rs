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

//! Unit tests for [`ActorSystem`](super::ActorSystem).

use alloc::vec::Vec;
use alloc::{collections::VecDeque, string::String};
use alloc::{string::ToString, sync::Arc};
use core::future::ready;
use core::sync::atomic::AtomicUsize;
use core::sync::atomic::Ordering;
use core::time::Duration;

use std::sync::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::setup::Setup;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Kill;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;

use super::ActorSystem;
use crate::kernel::actor::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdownConfig, CoordinatedShutdownId, CoordinatedShutdownSettings,
};
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::dead_letter::DeadLetterLogLimit;
use crate::kernel::actor::dead_letter::DeadLetterSettings;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::logging;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::EventSink;
use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::event;
use crate::kernel::event::EventStream;
use crate::kernel::executor::Executor;
use crate::kernel::tests;
use crate::kernel::tests::SenderThreadTrampoline;
/// The stage 4b red unit tests (design of #234, section 11.13.12).
///
/// They sit beside the tests of `ActorSystem` for one reason: the one
/// crate-internal read they use (the suspend count, which stage 4b makes a
/// production entry, 11.13.8) reaches the executor through the private
/// `executor` field, which only this module may read.
use alloc::format;
use alloc::string;
use alloc::vec;
use core::any;
use core::any::Any;
use std::panic;
#[cfg(feature = "test-support")]
use std::thread;
fn stage4b_suspend_counts(system: &mut ActorSystem, targets: &[&ActorRef]) -> Vec<Option<usize>> {
  let executor = &system.executor;
  targets.iter().map(|target| executor.suspend_count_of(target)).collect()
}

#[cfg(test)]
mod stage4b_tests;

/// The red unit test of #336 for a parent restarted by an escalation (design
/// of #234, section 11.13.20, T8). It reaches the executor through the private
/// `executor` field, as `stage4b_tests` does.
#[cfg(test)]
mod pre_restart_exception_tests;

/// The replay of `unsubscriber_turn_order.qnt` (#1429). It drives the executor
/// through the private `executor` field, so that an unsubscriber debug
/// publication stays open while its subscriber stops.
#[cfg(test)]
mod unsubscriber_turn_order_mbt_test;

/// The replay of `terminated_system_operations.qnt`: each operation on a
/// running and on a terminated system, as Pekko v2.0.0 does it. The ask
/// family is built with `blocking-api` only.
#[cfg(all(test, feature = "blocking-api"))]
mod terminated_system_operations_mbt_test;

/// The replay of `scheduler_close_order.qnt` (#2554). It reads whether the
/// wheel is open through the private `scheduler` field.
#[cfg(test)]
mod scheduler_close_order_mbt_test;

/// A logging filter factory that starts the unsubscriber during the system's
/// start (#1219). It reads the executor through the private `executor` field.
#[cfg(test)]
mod logging_filter_start_tests;

struct QueueBoundary {
  queue: Mutex<VecDeque<Envelope>>,
}

impl QueueBoundary {
  fn new() -> Self {
    Self { queue: Mutex::new(VecDeque::new()) }
  }
}

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.queue.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().is_empty()
  }

  fn close(&self) {}
}

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(QueueBoundary::new()))
}

/// Regression (review of PR #230): starting the dead letter listener
/// while the unsubscriber is active used to panic, because the executor
/// subscribed the listener while its own borrow was held, and the
/// subscription's watch borrows the executor again.
#[test]
fn starting_the_dead_letter_listener_after_the_unsubscriber_does_not_panic() {
  let mut system = system("DeadLetterListenerStart");
  system.event_stream().start_unsubscriber();
  let settings = DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, Some(Duration::from_secs(1)));
  let listener = system.start_dead_letter_listener(settings);
  assert_eq!(listener.path().to_string_without_address(), "/system/deadLetterListener");
}

struct NoOp;

impl Actor for NoOp {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Sink {
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    };
    Ok(())
  }
}

struct TargetEnvelope {
  target: ActorRef,
  text: &'static str,
}

struct ForwardTo {
  target: ActorRef,
}

struct Relay;

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<TargetEnvelope>() {
      context.tell(&target.target, Message::new(target.text));
    }
    if let Some(forward) = message.downcast_ref::<ForwardTo>() {
      forward.target.forward(Message::new("forwarded"), context);
    };
    Ok(())
  }
}

struct EndlessBoundary {
  polls: AtomicUsize,
  sink: Arc<Mutex<Vec<&'static str>>>,
  cap: usize,
  target: Mutex<Option<ActorRef>>,
}

impl EndlessBoundary {
  fn new(sink: Arc<Mutex<Vec<&'static str>>>, cap: usize) -> Self {
    Self { polls: AtomicUsize::new(0), sink, cap, target: Mutex::new(None) }
  }
}

impl ShardBoundary for EndlessBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    let polls = self.polls.fetch_add(1, Ordering::SeqCst);
    if self.sink.lock().unwrap().is_empty() && polls < self.cap {
      let target = self.target.lock().unwrap().clone();
      match target {
        | Some(target) => Some(Envelope::new(target.clone(), Message::new("queued"), target)),
        | None => None,
      }
    } else {
      None
    }
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

struct Recorder {
  seen: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.seen.lock().unwrap().push(context.sender());
    Ok(())
  }
}

#[test]
fn starts_running_with_the_given_name() {
  let system = system("PekkoCustomSpec");

  assert_eq!(system.name(), "PekkoCustomSpec");
  assert!(!system.is_terminated());
}

/// The message Pekko's `ActorSystemImpl` throws for the name `hallo welt`
/// (`ActorSystem.scala:837-840`).
const HALLO_WELT_REFUSED: &str =
  "invalid ActorSystem name [hallo welt], must contain only word characters (i.e. [a-zA-Z0-9] plus non-leading '-' or '_')";

/// Every constructor that takes a name refuses an invalid one with the
/// original's message, as `ActorSystem(name)` throws whichever overload
/// is called (#730).
#[test]
fn every_constructor_refuses_an_invalid_name_with_the_original_message() {
  type Constructor = fn(&str) -> ActorSystem;
  let constructors: [(&str, Constructor); 5] = [
    ("new", system),
    ("with_setup", |name| ActorSystem::with_setup(name, Arc::new(QueueBoundary::new()), ActorSystemSetup::empty())),
    ("with_failure_catcher", |name| {
      ActorSystem::with_failure_catcher(name, Arc::new(QueueBoundary::new()), Arc::new(tests::UnwindCatcher))
    }),
    ("with_setup_and_failure_catcher", |name| {
      ActorSystem::with_setup_and_failure_catcher(
        name,
        Arc::new(QueueBoundary::new()),
        ActorSystemSetup::empty(),
        Arc::new(tests::UnwindCatcher),
      )
    }),
    ("with_dead_letter_trampoline", |name| {
      ActorSystem::with_dead_letter_trampoline(
        name,
        Arc::new(QueueBoundary::new()),
        Arc::new(SenderThreadTrampoline::new()),
      )
    }),
  ];
  for (entry, construct) in constructors {
    let refused = panic::catch_unwind(|| construct("hallo welt")).expect_err(entry);
    let message = refused.downcast_ref::<String>().map(String::as_str).unwrap_or_default();
    assert_eq!(message, HALLO_WELT_REFUSED, "{entry}");
  }
}

#[derive(Debug, PartialEq)]
struct NamedSetup(&'static str);

impl Setup for NamedSetup {}

#[test]
fn a_system_created_without_a_setup_holds_an_empty_one() {
  let system = system("PekkoCustomSpec");

  assert_eq!(system.setup().get::<NamedSetup>(), None);
}

#[test]
fn a_system_created_with_a_setup_returns_it_and_runs_as_one_created_without() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&received);
  let setup = ActorSystemSetup::empty().with_setup(NamedSetup("first")).with_setup(NamedSetup("second"));
  let mut system = ActorSystem::with_setup("PekkoCustomSpec", Arc::new(QueueBoundary::new()), setup);

  assert_eq!(system.setup().get::<NamedSetup>(), Some(&NamedSetup("second")));
  assert_eq!(system.name(), "PekkoCustomSpec");
  assert!(!system.is_terminated());

  let sink = system.actor_of(Props::new(move || Sink { received: Arc::clone(&observer) }));
  sink.tell("hello", sink.clone());
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), alloc::vec!["hello"]);

  system.terminate_and_run();
  assert!(system.is_terminated());
  assert_eq!(system.setup().get::<NamedSetup>(), Some(&NamedSetup("second")));
}

#[test]
fn terminates_on_request() {
  let mut system = system("PekkoCustomSpec");

  system.terminate_and_run();

  assert!(system.is_terminated());
}

#[test]
fn terminating_twice_is_a_no_op() {
  let mut system = system("PekkoCustomSpec");

  system.terminate_and_run();
  system.terminate_and_run();

  assert!(system.is_terminated());
}

#[test]
fn creates_a_distinct_handle_for_each_actor() {
  let mut system = system("PekkoCustomSpec");

  let first = system.actor_of(Props::new(|| NoOp));
  let second = system.actor_of(Props::new(|| NoOp));

  assert_ne!(first, second);
}

#[test]
fn a_cloned_handle_equals_the_original() {
  let mut system = system("PekkoCustomSpec");

  let handle = system.actor_of(Props::new(|| NoOp));
  let copy = handle.clone();

  assert_eq!(copy, handle);
}

#[test]
fn run_until_idle_delivers_a_message_sent_from_the_test_thread() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&received);
  let mut system = system("PekkoCustomSpec");
  let sink = system.actor_of(Props::new(move || Sink { received: Arc::clone(&observer) }));

  sink.tell("hello", sink.clone());
  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), alloc::vec!["hello"]);
}

#[test]
fn a_message_to_another_actor_of_the_same_shard_stays_local() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&received);
  let mut system = system("PekkoCustomSpec");
  let relay = system.actor_of(Props::new(|| Relay));
  let sink = system.actor_of(Props::new(move || Sink { received: Arc::clone(&observer) }));

  relay.tell(TargetEnvelope { target: sink, text: "hello" }, relay.clone());
  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), alloc::vec!["hello"]);
}

#[test]
fn terminate_stops_delivery() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&received);
  let mut system = system("PekkoCustomSpec");
  let sink = system.actor_of(Props::new(move || Sink { received: Arc::clone(&observer) }));

  system.terminate();
  sink.tell("hello", sink.clone());
  system.run_until_idle();

  assert!(received.lock().unwrap().is_empty());
}

#[test]
fn forward_keeps_the_original_sender() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&seen);
  let mut system = system("PekkoCustomSpec");
  let sender = system.actor_of(Props::new(|| NoOp));
  let recorder = system.actor_of(Props::new(move || Recorder { seen: Arc::clone(&recorded) }));
  let relay = system.actor_of(Props::new(|| Relay));

  relay.tell(ForwardTo { target: recorder }, sender.clone());
  system.run_until_idle();

  assert_eq!(*seen.lock().unwrap(), alloc::vec![sender]);
}

#[test]
fn first_actors_of_two_systems_are_distinct() {
  let mut first_system = system("PekkoCustomSpec");
  let mut second_system = system("PekkoCustomSpec");

  let first = first_system.actor_of(Props::new(|| NoOp));
  let second = second_system.actor_of(Props::new(|| NoOp));

  assert_ne!(first, second);
}

#[test]
fn dropping_the_system_releases_the_boundary_and_its_queued_messages() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("ChannelBoundarySpec", Arc::clone(&boundary) as Arc<_>);
  let recipient = system.actor_of(Props::new(|| NoOp));
  let weak = Arc::downgrade(&boundary);

  recipient.tell("hello", recipient.clone());
  assert!(weak.upgrade().is_some());

  drop(system);
  drop(recipient);
  drop(boundary);

  assert!(weak.upgrade().is_none());
}

#[test]
fn terminating_then_telling_then_dropping_every_handle_releases_the_boundary() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("ChannelBoundarySpec", Arc::clone(&boundary) as Arc<_>);
  let recipient = system.actor_of(Props::new(|| NoOp));
  let weak = Arc::downgrade(&boundary);

  system.terminate();
  recipient.tell("hello", recipient.clone());

  drop(system);
  drop(recipient);
  drop(boundary);

  assert!(weak.upgrade().is_none());
}

#[test]
#[should_panic(expected = "terminat")]
fn actor_of_after_terminate_is_rejected() {
  let mut system = system("PekkoCustomSpec");

  system.terminate();
  system.actor_of(Props::new(|| NoOp));
}

#[test]
fn run_until_idle_delivers_from_the_boundary_while_the_queue_keeps_filling() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&received);
  let boundary = Arc::new(EndlessBoundary::new(Arc::clone(&received), 1000));
  let mut system = ActorSystem::new("PekkoCustomSpec", Arc::clone(&boundary) as Arc<_>);
  let sink = system.actor_of(Props::new(move || Sink { received: Arc::clone(&observer) }));
  // The sink starts in its own run (Pekko's `Create`); the boundary feeds it
  // once it has started.
  system.run_until_idle();
  *boundary.target.lock().unwrap() = Some(sink);

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), alloc::vec!["queued"]);
  assert!(boundary.polls.load(Ordering::SeqCst) < 1000, "the sink was starved by the boundary");
}

struct LocalSink {
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for LocalSink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    };
    Ok(())
  }
}

/// Sends the first message with `tell` (which posts to the boundary) and the
/// second with `context.tell` (which stays on the shard-local queue). Both
/// address the same actor, so the mix must still arrive in send order.
struct MixedSender {
  by_tell: ActorRef,
  by_context: ActorRef,
}

impl Actor for MixedSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"go") {
      return Ok(());
    }
    self.by_tell.tell("first", context.self_ref());
    context.tell(&self.by_context, Message::new("second"));
    Ok(())
  }
}

#[test]
fn a_local_message_from_one_sender_keeps_its_order_against_an_earlier_boundary_message() {
  let local_received = Arc::new(Mutex::new(Vec::new()));
  let local_observer = Arc::clone(&local_received);
  let mut system = system("PekkoCustomSpec");
  let local = system.actor_of(Props::new(move || LocalSink { received: Arc::clone(&local_observer) }));
  let sender = system.actor_of(Props::new(move || MixedSender { by_tell: local.clone(), by_context: local.clone() }));

  sender.tell("go", sender.clone());
  system.run_until_idle();

  assert_eq!(*local_received.lock().unwrap(), alloc::vec!["first", "second"]);
}

struct StopWatcher {
  observed: Arc<Mutex<Vec<Terminated>>>,
  watched: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StopWatcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.watched.lock().unwrap().as_ref() == Some(terminated.target()) {
        self.observed.lock().unwrap().push(terminated.clone());
      }
    };
    Ok(())
  }
}

struct FailingChild {
  failures: Arc<AtomicUsize>,
}

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.failures.fetch_add(1, Ordering::SeqCst);
    panic!("simulated failure");
  }
}

#[test]
fn a_child_started_with_the_stopping_strategy_stops_and_tells_its_watcher() {
  use crate::kernel::actor::supervision::SupervisorStrategy;
  use crate::kernel::tests::UnwindCatcher;

  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let failures = Arc::new(AtomicUsize::new(0));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let failures = Arc::clone(&failures);
      move || FailingChild { failures: Arc::clone(&failures) }
    }),
    Some("child"),
    SupervisorStrategy::stopping_strategy(),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell("boom", watcher.clone());
  system.run_until_idle();

  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert_eq!(seen[0].target(), &child);
  assert!(seen[0].existence_confirmed(), "a stopped child was watched before it stopped");
  assert_eq!(failures.load(Ordering::SeqCst), 1, "the stopping strategy let the child run again");
}

#[test]
fn a_function_ref_stops_running_its_handler_after_terminate() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&seen);
  let mut system = system("PekkoCustomSpec");
  let test_actor = system.function_ref("testActor", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      observer.lock().unwrap().push(*text);
    }
  });

  test_actor.tell("before", test_actor.clone());
  let before = seen.lock().unwrap().len();

  system.terminate_and_run();
  test_actor.tell("after", test_actor.clone());

  assert_eq!(before, 1, "the handler did not run before the terminate");
  assert_eq!(*seen.lock().unwrap(), alloc::vec!["before"], "the handler ran after the terminate");
}

#[test]
#[should_panic(expected = "terminat")]
fn function_ref_after_terminate_is_rejected() {
  let mut system = system("PekkoCustomSpec");
  system.terminate_and_run();

  system.function_ref("testActor", |_sender: Option<&ActorRef>, _message: Message| {});
}

#[test]
#[should_panic(expected = "terminat")]
fn weak_spawn_child_after_terminate_is_rejected() {
  let mut system = system("PekkoCustomSpec");
  let parent = system.actor_of(Props::new(|| NoOp));
  let weak = system.downgrade();
  system.terminate_and_run();

  weak.spawn_child(&parent, Props::new(|| NoOp), Some("late"), supervision::SupervisorStrategy::default_strategy());
}

#[test]
#[should_panic(expected = "terminat")]
fn weak_function_ref_after_terminate_is_rejected() {
  let mut system = system("PekkoCustomSpec");
  let weak = system.downgrade();
  system.terminate_and_run();

  weak.function_ref("late", |_sender: Option<&ActorRef>, _message: Message| {});
}

#[test]
fn watching_a_live_function_ref_sends_no_terminated() {
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let recorder = Arc::clone(&observed);
  let mut system = system("PekkoCustomSpec");
  let watcher = system.function_ref("watcher", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      recorder.lock().unwrap().push(terminated.clone());
    }
  });
  let target = system.function_ref("target", |_sender: Option<&ActorRef>, _message: Message| {});

  system.watch(&watcher, &target);
  system.run_until_idle();

  assert!(observed.lock().unwrap().is_empty(), "a live function reference was reported as terminated");
}

#[test]
fn watching_an_already_stopped_actor_of_this_shard_still_reports_it_once() {
  // A stopped reference of this shard must keep the immediate notice: the
  // silent watch is only for the detached/no-op reference the UidClash case
  // builds, so an ordinary stop-and-watch does not lose its Terminated.
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let mut system = system("PekkoCustomSpec");
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let target = system.actor_of(Props::new(|| NoOp));

  system.stop(&target);
  system.run_until_idle();
  *watched.lock().unwrap() = Some(target.clone());

  system.watch(&watcher, &target);
  system.run_until_idle();

  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "a stopped actor of this shard was not reported exactly once");
  assert!(!seen[0].existence_confirmed(), "a watch of an already stopped actor was reported as a confirmed existence");
  assert_eq!(seen[0].target(), &target, "the notice must name the stopped actor");
}

#[test]
fn stopping_a_parent_stops_its_child_first_and_tells_the_child_watcher() {
  let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let child_seen = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let parent_seen = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let mut system = system("PekkoCustomSpec");

  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let order = Arc::clone(&order);
      move || OrderedSink { order: Arc::clone(&order), label: "child delivered", stopped: "child stopped" }
    }),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );

  let child_watcher = system.actor_of(Props::new({
    let order = Arc::clone(&order);
    let child_seen = Arc::clone(&child_seen);
    move || TerminatedSink { order: Arc::clone(&order), seen: Arc::clone(&child_seen), label: "child terminated" }
  }));
  let parent_watcher = system.actor_of(Props::new({
    let order = Arc::clone(&order);
    let parent_seen = Arc::clone(&parent_seen);
    move || TerminatedSink { order: Arc::clone(&order), seen: Arc::clone(&parent_seen), label: "parent terminated" }
  }));

  system.watch(&child_watcher, &child);
  system.watch(&parent_watcher, &parent);
  let finished = Arc::clone(&order);
  let stopping = parent.clone();
  system.downgrade().on_termination(move |actor: &ActorRef| {
    if actor == &stopping {
      finished.lock().unwrap().push("parent stopped");
    }
  });

  // The stop of a top-level actor goes to `/user` as a `StopChild`, so the
  // guardian has to take it before the parent gets its `Terminate`
  // (`ActorSystem.scala:970-979`). The actors start first, then one step
  // carries the guardian's message, so a message sent after it reaches the
  // child while the parent's stop is already on its way.
  system.run_until_idle();
  system.stop(&parent);
  system.run_one();
  child.tell("late", parent.clone());
  system.run_until_idle();

  // Pekko orders the two notices only through the parent's stop: the parent
  // finishes stopping after its child has, and only then is its own
  // Terminated sent. The two watchers are different recipients, so the order
  // in which their notices arrive is not promised
  // (message-delivery-reliability.md:109-130).
  let order = order.lock().unwrap();
  assert!(!order.contains(&"child delivered"), "the stopped child handled a message: {order:?}");
  let child_stopped = order.iter().position(|label| *label == "child stopped").expect("the child ran post_stop");
  let parent_stopped = order.iter().position(|label| *label == "parent stopped").expect("the parent stopped");
  let parent_terminated =
    order.iter().position(|label| *label == "parent terminated").expect("the parent watcher was told");
  assert!(child_stopped < parent_stopped, "the parent finished stopping before its child stopped: {order:?}");
  assert!(child_stopped < parent_terminated, "the parent was reported stopped before its child stopped: {order:?}");
  assert_eq!(order.iter().filter(|label| **label == "child terminated").count(), 1, "{order:?}");
  assert_eq!(order.len(), 4, "{order:?}");
  drop(order);
  let child_notices = child_seen.lock().unwrap();
  assert_eq!(child_notices.len(), 1, "the child watcher was not told that the child stopped");
  assert!(child_notices[0].existence_confirmed());
  let parent_notices = parent_seen.lock().unwrap();
  assert_eq!(parent_notices.len(), 1, "the parent watcher was not told that the parent stopped");
  assert!(parent_notices[0].existence_confirmed());
}

struct OrderedSink {
  order: Arc<Mutex<Vec<&'static str>>>,
  label: &'static str,
  stopped: &'static str,
}

#[test]
fn stopping_a_watched_function_ref_tells_its_watcher_and_stops_its_handler() {
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let handled = Arc::new(AtomicUsize::new(0));
  let recorder = Arc::clone(&observed);
  let mut system = system("PekkoCustomSpec");
  let watcher = system.function_ref("watcher", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      recorder.lock().unwrap().push(terminated.clone());
    }
  });
  let counted = Arc::clone(&handled);
  let target = system.function_ref("target", move |_sender: Option<&ActorRef>, _message: Message| {
    counted.fetch_add(1, Ordering::SeqCst);
  });

  system.watch(&watcher, &target);
  system.run_until_idle();
  assert!(observed.lock().unwrap().is_empty(), "a live function reference was reported as terminated");

  system.stop(&target);
  system.run_until_idle();

  let notices = observed.lock().unwrap();
  assert_eq!(notices.len(), 1, "the watcher of a stopped function reference was not told");
  assert_eq!(notices[0].target(), &target);
  assert!(notices[0].existence_confirmed(), "a watched function reference was stopped after the watch");
  assert!(!notices[0].address_terminated());
  drop(notices);

  target.tell("after", target.clone());
  assert_eq!(handled.load(Ordering::SeqCst), 0, "a stopped function reference still ran its handler");
}

#[test]
fn stopping_a_function_ref_stops_its_child_first_and_tells_both_watchers() {
  let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let child_seen = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let target_seen = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let mut system = system("PekkoCustomSpec");

  let target = system.function_ref("target", |_sender: Option<&ActorRef>, _message: Message| {});
  let child = system.downgrade().spawn_child(
    &target,
    Props::new({
      let order = Arc::clone(&order);
      move || OrderedSink { order: Arc::clone(&order), label: "child delivered", stopped: "child stopped" }
    }),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );

  let child_watcher = system.actor_of(Props::new({
    let order = Arc::clone(&order);
    let child_seen = Arc::clone(&child_seen);
    move || TerminatedSink { order: Arc::clone(&order), seen: Arc::clone(&child_seen), label: "child terminated" }
  }));
  let target_watcher = system.actor_of(Props::new({
    let order = Arc::clone(&order);
    let target_seen = Arc::clone(&target_seen);
    move || TerminatedSink { order: Arc::clone(&order), seen: Arc::clone(&target_seen), label: "target terminated" }
  }));

  system.watch(&child_watcher, &child);
  system.watch(&target_watcher, &target);
  let finished = Arc::clone(&order);
  let stopping = target.clone();
  system.downgrade().on_termination(move |actor: &ActorRef| {
    if actor == &stopping {
      finished.lock().unwrap().push("target stopped");
    }
  });

  system.stop(&target);
  system.run_until_idle();

  // As for a parent actor: the function reference is reported stopped only
  // after its child has stopped, and the two watchers' notices are not
  // ordered against each other.
  let order = order.lock().unwrap();
  let child_stopped = order.iter().position(|label| *label == "child stopped").expect("the child ran post_stop");
  let target_stopped = order.iter().position(|label| *label == "target stopped").expect("the target stopped");
  let target_terminated =
    order.iter().position(|label| *label == "target terminated").expect("the target watcher was told");
  assert!(child_stopped < target_stopped, "a function reference finished stopping before its child: {order:?}");
  assert!(child_stopped < target_terminated, "a function reference stopped before its child: {order:?}");
  assert_eq!(order.iter().filter(|label| **label == "child terminated").count(), 1, "{order:?}");
  assert_eq!(order.len(), 4, "{order:?}");
  drop(order);
  let child_notices = child_seen.lock().unwrap();
  assert_eq!(child_notices.len(), 1, "the child watcher was not told that the child stopped");
  assert!(child_notices[0].existence_confirmed());
  let target_notices = target_seen.lock().unwrap();
  assert_eq!(target_notices.len(), 1, "the watcher of the function reference was not told");
  assert!(target_notices[0].existence_confirmed());
}

impl Actor for OrderedSink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.order.lock().unwrap().push(self.label);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.order.lock().unwrap().push(self.stopped);
    Ok(())
  }
}

struct TerminatedSink {
  order: Arc<Mutex<Vec<&'static str>>>,
  seen: Arc<Mutex<Vec<Terminated>>>,
  label: &'static str,
}

impl Actor for TerminatedSink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.order.lock().unwrap().push(self.label);
      self.seen.lock().unwrap().push(terminated.clone());
    };
    Ok(())
  }
}

struct PanicsOnRestart;

impl Actor for PanicsOnRestart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    panic!("simulated failure of postRestart");
  }
}

/// Fails the first message, so the default strategy re-creates it; the recipe
/// passed to `Props` then panics on the next creation, which puts the failure
/// in the executor's restart path.
struct FailsFirstMessage;

impl Actor for FailsFirstMessage {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }
}

fn fails_first_message_or_panics_on_recreation(creations: Arc<AtomicUsize>) -> Props {
  Props::new(move || {
    let created = creations.fetch_add(1, Ordering::SeqCst);
    assert!(created < 1, "simulated failure of the recipe");
    FailsFirstMessage
  })
}

#[test]
fn a_child_whose_post_restart_fails_is_stopped() {
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new(|| PanicsOnRestart),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell("boom", watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the failure of postRestart escaped the catcher");
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert!(seen[0].existence_confirmed(), "a stopping failure was reported as a late watch");
}

#[test]
fn a_child_whose_factory_fails_on_restart_is_stopped() {
  let creations = Arc::new(AtomicUsize::new(0));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    fails_first_message_or_panics_on_recreation(Arc::clone(&creations)),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell("boom", watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the failure of the recipe escaped the catcher");
  assert_eq!(creations.load(Ordering::SeqCst), 2, "the child was not re-created once after the failed message");
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert!(seen[0].existence_confirmed(), "a stopping failure was reported as a late watch");
}

/// Counts its own `post_stop`, so a restart that fails can show how often the
/// stopped old instance ran it. The default `pre_restart` runs `post_stop`, so a
/// stop path that runs it once more makes the old instance run it twice.
struct CountsPostStopOnRestartFailure {
  post_stops: Arc<AtomicUsize>,
}

impl Actor for CountsPostStopOnRestartFailure {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct CountsPostStopAndPanicsOnRestart {
  post_stops: Arc<AtomicUsize>,
}

impl Actor for CountsPostStopAndPanicsOnRestart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    panic!("simulated failure of postRestart");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn a_child_whose_factory_fails_stops_the_retained_instance_again() {
  let creations = Arc::new(AtomicUsize::new(0));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let creations = Arc::clone(&creations);
      let post_stops = Arc::clone(&post_stops);
      move || {
        let created = creations.fetch_add(1, Ordering::SeqCst);
        assert!(created < 1, "simulated failure of the recipe");
        CountsPostStopOnRestartFailure { post_stops: Arc::clone(&post_stops) }
      }
    }),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell("boom", watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the failure of the recipe escaped the catcher");
  assert_eq!(creations.load(Ordering::SeqCst), 2, "the child was not re-created once after the failed message");
  assert_eq!(
    post_stops.load(Ordering::SeqCst),
    2,
    "the retained instance must run post_stop in pre_restart and again on the parent's Stop"
  );
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert!(seen[0].existence_confirmed(), "a stopping failure was reported as a late watch");
}

#[test]
fn a_child_whose_post_restart_fails_stops_the_old_and_new_instances() {
  let post_stops = Arc::new(AtomicUsize::new(0));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let parent = system.actor_of(Props::new(|| NoOp));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let post_stops = Arc::clone(&post_stops);
      move || CountsPostStopAndPanicsOnRestart { post_stops: Arc::clone(&post_stops) }
    }),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell("boom", watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the failure of postRestart escaped the catcher");
  assert_eq!(
    post_stops.load(Ordering::SeqCst),
    2,
    "pre_restart stops the old instance and the parent's Stop stops the installed new instance"
  );
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert!(seen[0].existence_confirmed(), "a stopping failure was reported as a late watch");
}

/// Counts the creations of its recipe and its own `post_stop`, and panics in
/// `pre_start`, so a child that never starts can show how often the executor
/// tried and whether it stopped it as one that never started.
struct CountsStartupAndPostStop {
  post_stops: Arc<AtomicUsize>,
}

impl Actor for CountsStartupAndPostStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("simulated failure of preStart");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn a_child_whose_pre_start_always_fails_stops_under_the_default_strategy() {
  let creations = Arc::new(AtomicUsize::new(0));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let child = system.actor_of(Props::new({
    let creations = Arc::clone(&creations);
    let post_stops = Arc::clone(&post_stops);
    move || {
      creations.fetch_add(1, Ordering::SeqCst);
      CountsStartupAndPostStop { post_stops: Arc::clone(&post_stops) }
    }
  }));
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);
  system.run_until_idle();

  assert_eq!(creations.load(Ordering::SeqCst), 1, "the child was created more than once for a failed start");
  assert_eq!(post_stops.load(Ordering::SeqCst), 0, "a child that never started ran post_stop");
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
}

#[test]
fn a_child_told_to_kill_stops_under_the_default_strategy() {
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let pre_restarts = Arc::new(AtomicUsize::new(0));
  let post_restarts = Arc::new(AtomicUsize::new(0));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let child = system.actor_of(Props::new({
    let received = Arc::clone(&received);
    let pre_restarts = Arc::clone(&pre_restarts);
    let post_restarts = Arc::clone(&post_restarts);
    let post_stops = Arc::clone(&post_stops);
    move || CountsLifecycleHooks {
      received: Arc::clone(&received),
      pre_restarts: Arc::clone(&pre_restarts),
      post_restarts: Arc::clone(&post_restarts),
      post_stops: Arc::clone(&post_stops),
    }
  }));
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell(Kill, watcher.clone());
  system.run_until_idle();
  child.tell("ping", watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the kill escaped the catcher");
  assert_eq!(pre_restarts.load(Ordering::SeqCst), 0, "a killed child ran pre_restart");
  assert_eq!(post_restarts.load(Ordering::SeqCst), 0, "a killed child ran post_restart");
  assert_eq!(post_stops.load(Ordering::SeqCst), 1, "a killed child did not run post_stop exactly once");
  assert!(received.lock().unwrap().is_empty(), "a killed child answered a message sent after the kill");
  let seen = observed.lock().unwrap();
  assert_eq!(seen.len(), 1, "the watcher did not receive exactly one Terminated");
  assert!(seen[0].existence_confirmed(), "a stopping failure was reported as a late watch");
}

struct CountsLifecycleHooks {
  received: Arc<Mutex<Vec<&'static str>>>,
  pre_restarts: Arc<AtomicUsize>,
  post_restarts: Arc<AtomicUsize>,
  post_stops: Arc<AtomicUsize>,
}

impl Actor for CountsLifecycleHooks {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.pre_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Fails its first `failures` starts, then starts for real and answers strings.
struct FailsStartUntil {
  attempts: Arc<AtomicUsize>,
  failures: usize,
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for FailsStartUntil {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
    assert!(attempt >= self.failures, "simulated failure of preStart");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    };
    Ok(())
  }
}

#[test]
fn a_start_failure_is_offered_to_the_decider() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let parent = system.actor_of(Props::new(|| NoOp));
  let strategy = supervision::SupervisorStrategy::one_for_one(3).with_decider(|_child, failure| match failure.kind() {
    | FailureKind::Initialization => Directive::Restart,
    | FailureKind::MessageHandling | FailureKind::Killed | FailureKind::DeathPact | FailureKind::PostRestart => {
      Directive::Stop
    },
    | FailureKind::NonException => Directive::Escalate,
  });
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let attempts = Arc::clone(&attempts);
      let received = Arc::clone(&received);
      move || FailsStartUntil { attempts: Arc::clone(&attempts), failures: 1, received: Arc::clone(&received) }
    }),
    Some("child"),
    strategy,
  );
  system.run_until_idle();
  assert_eq!(attempts.load(Ordering::SeqCst), 2, "the decider was not asked about the start failure");

  child.tell("hello", child.clone());
  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), alloc::vec!["hello"], "the child restarted by the decider did not answer");
}

#[test]
fn a_name_is_free_again_after_a_child_that_failed_its_start_stopped() {
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let parent = system.actor_of(Props::new(|| NoOp));
  let failed = system.downgrade().spawn_child(
    &parent,
    Props::new(|| CountsStartupAndPostStop { post_stops: Arc::new(AtomicUsize::new(0)) }),
    Some("bob"),
    supervision::SupervisorStrategy::stopping_strategy(),
  );
  system.run_until_idle();
  assert!(system.is_actor_terminated(&failed), "the child that failed its start is still alive");

  let replacement = system.downgrade().spawn_child(
    &parent,
    Props::new(|| NoOp),
    Some("bob"),
    supervision::SupervisorStrategy::default_strategy(),
  );

  assert_eq!(replacement.path().name(), "bob");
  assert!(!system.is_actor_terminated(&replacement), "the replacement child is not alive");
}

#[test]
#[should_panic(expected = "actor name [bob] is not unique!")]
fn weak_spawn_child_with_a_live_name_is_refused() {
  let mut system = system("PekkoCustomSpec");
  let parent = system.actor_of(Props::new(|| NoOp));
  let first = system.downgrade().spawn_child(
    &parent,
    Props::new(|| NoOp),
    Some("bob"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  assert!(!system.is_actor_terminated(&first));

  system.downgrade().spawn_child(
    &parent,
    Props::new(|| NoOp),
    Some("bob"),
    supervision::SupervisorStrategy::default_strategy(),
  );
}

/// Asks to stop `victim` and then fails while handling the same message.
struct StopsAChildThenFails {
  victim: ActorRef,
}

impl Actor for StopsAChildThenFails {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"boom") {
      context.stop(&self.victim);
      panic!("simulated failure");
    };
    Ok(())
  }
}

#[test]
fn a_stop_requested_before_a_failure_still_runs() {
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  let mut system = ActorSystem::with_failure_catcher("PekkoCustomSpec", boundary, Arc::new(tests::UnwindCatcher));
  let victim = system.actor_of(Props::new(|| NoOp));
  let failing = system.actor_of(Props::new({
    let victim = victim.clone();
    move || StopsAChildThenFails { victim: victim.clone() }
  }));

  failing.tell("boom", failing.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the failure escaped the catcher");
  assert!(system.is_actor_terminated(&victim), "the stop requested before the failure was lost");
}

/// One recorded log event: its cause name and its message.
type RecordedEvent = (Option<string::String>, Option<string::String>);

/// Records the log events the executor publishes, so a test can count the
/// failures of a child-terminated hook.
struct RecordingSink {
  events: Arc<Mutex<Vec<RecordedEvent>>>,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn logging::LogEvent) {
    let cause = event.cause_name().map(string::String::from);
    self.events.lock().unwrap().push((cause, event.message().map(string::String::from)));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[test]
fn the_dead_letter_listener_publishes_to_the_event_sink_installed_after_it_started() {
  let mut system = system("DeadLetterListenerLateSink");
  let settings = DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None);
  let _listener = system.start_dead_letter_listener(settings);
  let events = Arc::new(Mutex::new(Vec::new()));
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));

  let dead_letters = system.dead_letters();
  dead_letters.tell("hello", dead_letters.clone());
  system.run_until_idle();

  let recorded = events.lock().unwrap();
  assert!(
    recorded.iter().any(|(_, message)| message.as_deref().is_some_and(|text| text.contains("was not delivered"))),
    "the listener kept the sink captured at its start: {recorded:?}"
  );
}

fn with_catcher(name: &str) -> ActorSystem {
  let boundary: Arc<dyn ShardBoundary> = Arc::new(QueueBoundary::new());
  ActorSystem::with_failure_catcher(name, boundary, Arc::new(tests::UnwindCatcher))
}

/// Creates a grandchild named "grand" and then fails its start, so the stop
/// path has to clean up the child the failed attempt left behind.
struct StartsGrandThenFails {
  grand: Arc<Mutex<Option<ActorRef>>>,
  post_stops: Arc<AtomicUsize>,
}

impl Actor for StartsGrandThenFails {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let grand = context.actor_of(Props::new(|| NoOp), "grand").expect("the grandchild name must be free");
    *self.grand.lock().unwrap() = Some(grand);
    panic!("simulated failure of preStart");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Starts the failing child, then reuses its name once it has stopped.
struct StartsAFailingChild {
  hooks: Arc<AtomicUsize>,
  grand: Arc<Mutex<Option<ActorRef>>>,
  post_stops: Arc<AtomicUsize>,
  results: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for StartsAFailingChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(text) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    if *text == "spawn" {
      let grand = Arc::clone(&self.grand);
      let post_stops = Arc::clone(&self.post_stops);
      let created = context.actor_of(
        Props::new(move || StartsGrandThenFails { grand: Arc::clone(&grand), post_stops: Arc::clone(&post_stops) }),
        "boom",
      );
      self.results.lock().unwrap().push(if created.is_ok() { "spawned" } else { "refused" });
    } else if *text == "respawn" {
      match context.actor_of(Props::new(|| NoOp), "boom") {
        | Ok(kid) if !context.is_terminated(&kid) => self.results.lock().unwrap().push("reused-live"),
        | Ok(_) => self.results.lock().unwrap().push("reused-dead"),
        | Err(_) => self.results.lock().unwrap().push("blocked"),
      }
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    let hooks = Arc::clone(&self.hooks);
    supervision::SupervisorStrategy::one_for_one(3).with_child_terminated(move |_context, _child, _siblings| {
      hooks.fetch_add(1, Ordering::SeqCst);
    })
  }
}

#[test]
fn a_child_that_fails_its_start_stops_its_children_frees_its_name_and_runs_the_parent_hook() {
  let hooks = Arc::new(AtomicUsize::new(0));
  let grand = Arc::new(Mutex::new(None));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let results = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let hooks = Arc::clone(&hooks);
    let grand = Arc::clone(&grand);
    let post_stops = Arc::clone(&post_stops);
    let results = Arc::clone(&results);
    move || StartsAFailingChild {
      hooks: Arc::clone(&hooks),
      grand: Arc::clone(&grand),
      post_stops: Arc::clone(&post_stops),
      results: Arc::clone(&results),
    }
  }));

  parent.tell("spawn", parent.clone());
  system.run_until_idle();

  assert_eq!(*results.lock().unwrap(), alloc::vec!["spawned"]);
  let grand = grand.lock().unwrap().clone().expect("the failing start created a grandchild");
  assert!(system.is_actor_terminated(&grand), "the grandchild of the failed start is still alive");
  assert_eq!(hooks.load(Ordering::SeqCst), 1, "the parent hook did not run once for the stopped child");
  assert_eq!(post_stops.load(Ordering::SeqCst), 0, "a never-started instance ran post_stop");

  parent.tell("respawn", parent.clone());
  system.run_until_idle();
  assert_eq!(
    *results.lock().unwrap(),
    alloc::vec!["spawned", "reused-live"],
    "the name of the stopped child was not reusable"
  );
}

/// Starts a named worker on every start attempt and fails the first one.
struct StartsWorkerThenFailsOnce {
  attempts: Arc<AtomicUsize>,
  results: Arc<Mutex<Vec<&'static str>>>,
  workers: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for StartsWorkerThenFailsOnce {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
    let worker = context.actor_of(Props::new(|| NoOp), "worker");
    self.results.lock().unwrap().push(if worker.is_ok() { "worker-spawned" } else { "worker-refused" });
    if let Ok(worker) = worker {
      self.workers.lock().unwrap().push(worker);
    }
    assert!(attempt != 1, "simulated initialization failure");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts the worker actor above on demand under a strategy that retries a
/// failed start.
struct SpawnsRestartingChild {
  attempts: Arc<AtomicUsize>,
  results: Arc<Mutex<Vec<&'static str>>>,
  workers: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for SpawnsRestartingChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"start") {
      return Ok(());
    }
    let attempts = Arc::clone(&self.attempts);
    let results = Arc::clone(&self.results);
    let workers = Arc::clone(&self.workers);
    let started = context.actor_of(
      Props::new(move || StartsWorkerThenFailsOnce {
        attempts: Arc::clone(&attempts),
        results: Arc::clone(&results),
        workers: Arc::clone(&workers),
      }),
      "restarting",
    );
    self.results.lock().unwrap().push(if started.is_ok() { "started" } else { "refused" });
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    supervision::SupervisorStrategy::one_for_one_restarting_initialization_failures(3)
  }
}

#[test]
fn a_retried_start_does_not_keep_the_children_of_the_failed_attempt() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let results = Arc::new(Mutex::new(Vec::new()));
  let workers = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let attempts = Arc::clone(&attempts);
    let results = Arc::clone(&results);
    let workers = Arc::clone(&workers);
    move || SpawnsRestartingChild {
      attempts: Arc::clone(&attempts),
      results: Arc::clone(&results),
      workers: Arc::clone(&workers),
    }
  }));

  parent.tell("start", parent.clone());
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2, "the failed start was not retried exactly once");
  // The child starts in its own run, after `actor_of` has returned to the
  // parent (Pekko's `Dispatch.init` only enqueues `Create`,
  // Dispatch.scala:108), so the parent's record is not ordered against the
  // child's.
  let mut results = results.lock().unwrap().clone();
  results.sort_unstable();
  assert_eq!(
    results,
    alloc::vec!["started", "worker-spawned", "worker-spawned"],
    "the retried start did not reuse the name its first attempt took"
  );
  let workers = workers.lock().unwrap();
  assert_eq!(workers.len(), 2, "each attempt should have started its own worker");
  assert!(system.is_actor_terminated(&workers[0]), "the worker of the failed attempt survived the retry");
  assert!(!system.is_actor_terminated(&workers[1]), "the worker of the retried attempt is not alive");
}

/// Fails its first start under a strategy that stops its children. Later starts
/// come with the default strategy and a child that fails once.
struct ChangesStrategyAfterFailedStart {
  is_first: bool,
  child_starts: Arc<AtomicUsize>,
}

impl Actor for ChangesStrategyAfterFailedStart {
  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    if self.is_first {
      supervision::SupervisorStrategy::stopping_strategy()
    } else {
      supervision::SupervisorStrategy::default_strategy()
    }
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(!self.is_first, "simulated initialization failure");
    let starts = Arc::clone(&self.child_starts);
    let child = context.actor_of(
      Props::new(move || {
        starts.fetch_add(1, Ordering::SeqCst);
        FailsOnMessage
      }),
      "child",
    )?;
    child.tell("boom", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct FailsOnMessage;

impl Actor for FailsOnMessage {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("simulated failure");
  }
}

#[test]
fn a_retried_start_replaces_the_strategy_of_the_failed_attempt() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let child_starts = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("RetriedStrategy");
  let parent = system.actor_of(Props::new(|| NoOp));
  let props = Props::new({
    let (attempts, child_starts) = (Arc::clone(&attempts), Arc::clone(&child_starts));
    move || ChangesStrategyAfterFailedStart {
      is_first: attempts.fetch_add(1, Ordering::SeqCst) == 0,
      child_starts: Arc::clone(&child_starts),
    }
  });
  let retrying = supervision::SupervisorStrategy::one_for_one_restarting_initialization_failures(1);

  system.downgrade().spawn_child(&parent, props, Some("retried"), retrying);
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2, "the failed start was not retried exactly once");
  assert_eq!(child_starts.load(Ordering::SeqCst), 2, "the strategy of the failed attempt stopped the child");
}

/// Checks its own liveness from every hook it runs.
struct ReportsItsOwnLiveness {
  seen: Arc<Mutex<Vec<(&'static str, bool)>>>,
  parent: Option<ActorRef>,
}

impl Actor for ReportsItsOwnLiveness {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("pre_start", context.is_terminated(&me)));
    if let Some(parent) = self.parent.clone() {
      let terminated = context.is_terminated(&parent);
      self.seen.lock().unwrap().push(("child_pre_start_parent", terminated));
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("receive", context.is_terminated(&me)));
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("post_restart", context.is_terminated(&me)));
    Ok(())
  }
}

struct StartsLiveChild {
  seen: Arc<Mutex<Vec<(&'static str, bool)>>>,
}

impl Actor for StartsLiveChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("pre_start", context.is_terminated(&me)));
    let seen = Arc::clone(&self.seen);
    let parent = me;
    let _ = context.actor_of_with_strategy(
      Props::new(move || ReportsItsOwnLiveness { seen: Arc::clone(&seen), parent: Some(parent.clone()) }),
      supervision::SupervisorStrategy::default_strategy(),
    );
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("receive", context.is_terminated(&me)));
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure");
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.seen.lock().unwrap().push(("post_restart", context.is_terminated(&me)));
    Ok(())
  }
}

#[test]
fn an_actor_is_not_terminated_while_it_runs() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let seen = Arc::clone(&seen);
    move || StartsLiveChild { seen: Arc::clone(&seen) }
  }));

  parent.tell("check", parent.clone());
  parent.tell("boom", parent.clone());
  system.run_until_idle();

  let seen = seen.lock().unwrap();
  for label in ["pre_start", "child_pre_start_parent", "receive", "post_restart"] {
    assert!(seen.iter().any(|(name, _)| *name == label), "the {label} check did not run");
  }
  for (label, terminated) in seen.iter() {
    assert!(!*terminated, "the actor was reported terminated inside {label}");
  }
}

/// Stops itself from `pre_start`, so the parent's hook must wait until the
/// parent frame has finished.
struct StopsItselfInPreStart;

impl Actor for StopsItselfInPreStart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    context.stop(&me);
    Ok(())
  }
}

struct StartsSelfStoppingChild {
  hooks: Arc<AtomicUsize>,
  hook_liveness: Arc<Mutex<Vec<bool>>>,
}

impl Actor for StartsSelfStoppingChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"go") {
      let _ = context.actor_of(Props::new(|| StopsItselfInPreStart), "selfstop");
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    let hooks = Arc::clone(&self.hooks);
    let hook_liveness = Arc::clone(&self.hook_liveness);
    supervision::SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, _child, _siblings| {
      let me = context.self_ref();
      hook_liveness.lock().unwrap().push(context.is_terminated(&me));
      hooks.fetch_add(1, Ordering::SeqCst);
    })
  }
}

#[test]
fn a_child_that_stops_itself_while_starting_still_runs_the_parent_hook_once() {
  let hooks = Arc::new(AtomicUsize::new(0));
  let hook_liveness = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let hooks = Arc::clone(&hooks);
    let hook_liveness = Arc::clone(&hook_liveness);
    move || StartsSelfStoppingChild { hooks: Arc::clone(&hooks), hook_liveness: Arc::clone(&hook_liveness) }
  }));

  parent.tell("go", parent.clone());
  system.run_until_idle();

  assert_eq!(hooks.load(Ordering::SeqCst), 1, "the parent hook did not run exactly once");
  assert_eq!(*hook_liveness.lock().unwrap(), alloc::vec![false], "the parent was terminated inside its hook");
}

/// A parent whose child-terminated hook panics.
struct PanickingHookParent {
  strategy: supervision::SupervisorStrategy,
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for PanickingHookParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(text) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    if *text == "go" {
      let kid = context.actor_of(Props::new(|| NoOp), "kid").expect("the kid name must be free");
      context.stop(&kid);
    } else if *text == "ping" {
      self.received.lock().unwrap().push("ping");
      context.sender().tell("pong", context.self_ref());
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn a_panicking_child_terminated_hook_leaves_the_parent_alive_and_logs_once() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let received = Arc::new(Mutex::new(Vec::new()));
  let replies = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let observer = system.function_ref("observer", {
    let replies = Arc::clone(&replies);
    move |_sender: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(*text);
      }
    }
  });
  let parent = system.actor_of(Props::new({
    let received = Arc::clone(&received);
    move || PanickingHookParent {
      strategy: supervision::SupervisorStrategy::one_for_one(3)
        .with_child_terminated(|_context, _child, _siblings| panic!("simulated hook failure")),
      received: Arc::clone(&received),
    }
  }));

  parent.tell("go", parent.clone());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&parent), "the parent cell was lost when its hook panicked");
  parent.tell("ping", observer);
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), alloc::vec!["ping"], "the parent no longer handled messages");
  assert_eq!(*replies.lock().unwrap(), alloc::vec!["pong"], "the parent did not answer after its hook panicked");

  let events = events.lock().unwrap();
  let failures: Vec<_> = events
    .iter()
    .filter(|(cause, message)| {
      cause.as_deref() == Some("IllegalStateException") && message.as_deref() == Some("handleChildTerminated failed")
    })
    .collect();
  assert_eq!(failures.len(), 1, "the hook failure was not logged exactly once: {events:?}");
}

/// The message every panicking decider raises, so a test can count its log.
const DECIDER_PANIC_MESSAGE: &str = "simulated decider panic";

/// Returns a strategy whose decider panics only for `failure`, so a test can
/// make the supervisor's decision fail at one failure kind while the other
/// kinds keep the strategy's answer.
fn strategy_with_a_panicking_decider(failure: FailureKind) -> supervision::SupervisorStrategy {
  supervision::SupervisorStrategy::one_for_one(3).with_decider(move |_child, cause| {
    assert!(cause.kind() != failure, "{}", DECIDER_PANIC_MESSAGE);
    Directive::Restart
  })
}

/// Returns how many decider failures the sink recorded.
///
/// A single decider panic must be reported once, carrying the panic payload's
/// type name (`alloc::string::String` for formatted `panic!("{}", ...)`) and
/// message, so a test counts the events with both facts instead of trusting a
/// substring somewhere in the log.
fn decider_failures(events: &Arc<Mutex<Vec<RecordedEvent>>>) -> usize {
  events
    .lock()
    .unwrap()
    .iter()
    .filter(|(cause, message)| {
      cause.as_deref() == Some(any::type_name::<String>()) && message.as_deref() == Some(DECIDER_PANIC_MESSAGE)
    })
    .count()
}

/// Counts its own restarts and answers `ping`, so a test can tell whether the
/// supervising parent was restarted by its parent's strategy.
struct CountsSupervisorRestarts {
  post_restarts: Arc<AtomicUsize>,
}

impl Actor for CountsSupervisorRestarts {
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Starts a supervisor child in `pre_start` with the default strategy, so the
/// supervisor inherits this actor's strategy as a grandchild would.
struct StartsSupervisor {
  supervisor: Arc<Mutex<Option<ActorRef>>>,
  post_restarts: Arc<AtomicUsize>,
}

impl Actor for StartsSupervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let post_restarts = Arc::clone(&self.post_restarts);
    let supervisor = context
      .actor_of(
        Props::new(move || CountsSupervisorRestarts { post_restarts: Arc::clone(&post_restarts) }),
        "supervisor",
      )
      .expect("the supervisor name must be free");
    *self.supervisor.lock().unwrap() = Some(supervisor);
    Ok(())
  }
}

#[test]
fn a_panicking_decider_on_a_message_failure_restarts_the_supervisor_and_keeps_the_child() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let post_restarts = Arc::new(AtomicUsize::new(0));
  let supervisor_handle = Arc::new(Mutex::new(None));
  let replies = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let observer = system.function_ref("observer", {
    let replies = Arc::clone(&replies);
    move |_sender: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(*text);
      }
    }
  });
  let _grandparent = system.actor_of(Props::new({
    let supervisor = Arc::clone(&supervisor_handle);
    let post_restarts = Arc::clone(&post_restarts);
    move || StartsSupervisor { supervisor: Arc::clone(&supervisor), post_restarts: Arc::clone(&post_restarts) }
  }));
  system.run_until_idle();
  let supervisor = supervisor_handle.lock().unwrap().clone().expect("the grandparent started its supervisor");

  let child = system.downgrade().spawn_child(
    &supervisor,
    Props::new(|| CountsRestarts { post_restarts: Arc::new(AtomicUsize::new(0)) }),
    Some("kid"),
    strategy_with_a_panicking_decider(FailureKind::MessageHandling),
  );

  child.tell("boom", child.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the decider panic escaped the executor");
  assert!(!system.is_actor_terminated(&supervisor), "the supervising parent was not restarted");
  assert_eq!(post_restarts.load(Ordering::SeqCst), 1, "the supervising parent was not restarted exactly once");
  assert!(!system.is_actor_terminated(&child), "the failing child was stopped instead of leaving it to the supervisor");
  assert_eq!(
    decider_failures(&events),
    1,
    "the decider failure was not logged exactly once: {:?}",
    *events.lock().unwrap()
  );

  supervisor.tell("ping", observer);
  system.run_until_idle();
  assert_eq!(*replies.lock().unwrap(), alloc::vec!["pong"], "the restarted supervisor did not answer");

  let started_after = system.actor_of(Props::new(|| NoOp));
  assert!(!system.is_actor_terminated(&started_after), "the executor did not start an actor after the panic");
}

/// Starts a supervisor child that inherits this actor's stopping strategy, so
/// the supervisor's own failure is stopped by its parent's strategy.
struct StartsStoppingSupervisor {
  supervisor: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StartsStoppingSupervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let supervisor = context.actor_of(Props::new(|| NoOp), "supervisor").expect("the supervisor name must be free");
    *self.supervisor.lock().unwrap() = Some(supervisor);
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    supervision::SupervisorStrategy::stopping_strategy()
  }
}

#[test]
fn a_panicking_decider_on_a_start_failure_stops_the_idle_supervisor_and_frees_its_name() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let supervisor_handle = Arc::new(Mutex::new(None));
  let mut system = with_catcher("PekkoCustomSpec");
  // The default dead letter listener is a system actor, so the guardians
  // already hold their parent entries; only the stopped supervisor must go.
  let baseline_parent_entries = system.executor.parent_entry_count();
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let grandparent = system.actor_of(Props::new({
    let supervisor = Arc::clone(&supervisor_handle);
    move || StartsStoppingSupervisor { supervisor: Arc::clone(&supervisor) }
  }));
  system.run_until_idle();
  let supervisor = supervisor_handle.lock().unwrap().clone().expect("the grandparent started its supervisor");

  // The child starts, and its parent decides, in the runs after the spawn
  // (Pekko's `Create` and `Failed`), so the decider panic is caught there.
  let spawned = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let child = system.downgrade().spawn_child(
      &supervisor,
      Props::new(|| FailsStartUntil {
        attempts: Arc::new(AtomicUsize::new(0)),
        failures: 1,
        received: Arc::new(Mutex::new(Vec::new())),
      }),
      Some("kid"),
      strategy_with_a_panicking_decider(FailureKind::Initialization),
    );
    system.run_until_idle();
    child
  }));
  let Ok(child) = spawned else {
    panic!("the decider panic escaped the executor");
  };

  assert!(system.is_actor_terminated(&child), "the child whose start failed is still alive");
  assert!(
    system.is_actor_terminated(&supervisor),
    "the supervising parent was not stopped by the grandparent's strategy"
  );
  assert_eq!(
    system.executor.parent_entry_count(),
    baseline_parent_entries + 1,
    "a stopped supervisor left an entry in the parent registry"
  );
  assert_eq!(
    decider_failures(&events),
    1,
    "the decider failure was not logged exactly once: {:?}",
    *events.lock().unwrap()
  );

  let replacement = system.downgrade().spawn_child(
    &grandparent,
    Props::new(|| NoOp),
    Some("supervisor"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  assert!(!system.is_actor_terminated(&replacement), "the name of the stopped supervisor was not reusable");

  let started_after = system.actor_of(Props::new(|| NoOp));
  assert!(!system.is_actor_terminated(&started_after), "the executor did not start an actor after the panic");
}

#[test]
fn a_panicking_decider_on_a_kill_stops_the_supervisor_and_tells_the_watcher() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::new(Mutex::new(Vec::<Terminated>::new()));
  let watched = Arc::new(Mutex::new(None));
  let supervisor_handle = Arc::new(Mutex::new(None));
  let mut system = with_catcher("PekkoCustomSpec");
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let _grandparent = system.actor_of(Props::new({
    let supervisor = Arc::clone(&supervisor_handle);
    move || StartsStoppingSupervisor { supervisor: Arc::clone(&supervisor) }
  }));
  system.run_until_idle();
  let supervisor = supervisor_handle.lock().unwrap().clone().expect("the grandparent started its supervisor");
  let watcher = system.actor_of(Props::new({
    let observed = Arc::clone(&observed);
    let watched = Arc::clone(&watched);
    move || StopWatcher { observed: Arc::clone(&observed), watched: Arc::clone(&watched) }
  }));
  let child = system.downgrade().spawn_child(
    &supervisor,
    Props::new(|| NoOp),
    Some("kid"),
    strategy_with_a_panicking_decider(FailureKind::Killed),
  );
  *watched.lock().unwrap() = Some(child.clone());
  system.watch(&watcher, &child);

  child.tell(Kill, watcher.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));

  assert!(outcome.is_ok(), "the decider panic escaped the executor");
  assert!(
    system.is_actor_terminated(&supervisor),
    "the supervising parent was not stopped by the grandparent's strategy"
  );
  assert!(system.is_actor_terminated(&child), "the killed child is still alive");
  assert_eq!(observed.lock().unwrap().len(), 1, "the watcher did not receive exactly one Terminated");
  assert_eq!(
    decider_failures(&events),
    1,
    "the decider failure was not logged exactly once: {:?}",
    *events.lock().unwrap()
  );
}

/// Records both creation results so a failed start cannot hide a name refusal
/// after the supervising actor restarts.
struct StartsKidUnderPanickingDecider {
  restarts: Arc<AtomicUsize>,
  started: Arc<Mutex<Vec<Result<ActorRef, ActorCreationError>>>>,
  kid: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StartsKidUnderPanickingDecider {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(text) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    if *text == "go" {
      let outcome = context.actor_of(
        Props::new(|| FailsStartUntil {
          attempts: Arc::new(AtomicUsize::new(0)),
          failures: 1,
          received: Arc::new(Mutex::new(Vec::new())),
        }),
        "bob",
      );
      if let Ok(kid) = &outcome {
        *self.kid.lock().unwrap() = Some(kid.clone());
      }
      self.started.lock().unwrap().push(outcome);
    } else if *text == "respawn" {
      let outcome = context.actor_of(Props::new(|| NoOp), "bob");
      self.started.lock().unwrap().push(outcome);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    strategy_with_a_panicking_decider(FailureKind::Initialization)
  }
}

#[test]
fn a_restarted_supervisor_reuses_the_name_of_a_child_that_failed_to_start() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let restarts = Arc::new(AtomicUsize::new(0));
  let started = Arc::new(Mutex::new(Vec::new()));
  let kid_handle = Arc::new(Mutex::new(None));
  let mut system = with_catcher("PekkoCustomSpec");
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let parent = system.actor_of(Props::new({
    let restarts = Arc::clone(&restarts);
    let started = Arc::clone(&started);
    let kid = Arc::clone(&kid_handle);
    move || StartsKidUnderPanickingDecider {
      restarts: Arc::clone(&restarts),
      started: Arc::clone(&started),
      kid: Arc::clone(&kid),
    }
  }));

  parent.tell("go", parent.clone());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));
  assert!(outcome.is_ok(), "the decider panic escaped the executor");

  parent.tell("respawn", parent.clone());
  system.run_until_idle();

  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the supervising parent was not restarted exactly once");
  {
    let started = started.lock().unwrap();
    assert_eq!(started.len(), 2, "both creation requests must be observed");
    assert!(started[0].is_ok(), "the initial name was refused: {:?}", started[0]);
    assert!(started[1].is_ok(), "bob was refused after the supervisor restarted: {:?}", started[1]);
    assert_ne!(started[0], started[1], "the replacement must be a new child");
  }
  let kid = kid_handle.lock().unwrap().clone().expect("the child was started before the decider panicked");
  assert!(system.is_actor_terminated(&kid), "the default restart hook left the uninitialized child alive");
  assert_eq!(
    decider_failures(&events),
    1,
    "the decider failure was not logged exactly once: {:?}",
    *events.lock().unwrap()
  );
}

struct RecordsRestartOrder {
  order: Arc<Mutex<Vec<&'static str>>>,
  label: &'static str,
}

impl Actor for RecordsRestartOrder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("restart the parent");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.order.lock().unwrap().push(self.label);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.order.lock().unwrap().push("restarted");
    Ok(())
  }
}

#[test]
fn default_pre_restart_stops_all_children_before_the_parent_post_stop() {
  let order = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let order = Arc::clone(&order);
    move || RecordsRestartOrder { order: Arc::clone(&order), label: "parent" }
  }));
  let mut children = Vec::new();
  for label in ["first-child", "second-child"] {
    let order = Arc::clone(&order);
    children.push(system.downgrade().spawn_child(
      &parent,
      Props::new(move || RecordsRestartOrder { order: Arc::clone(&order), label }),
      Some(label),
      supervision::SupervisorStrategy::default_strategy(),
    ));
  }

  parent.tell("boom", parent.clone());
  system.run_until_idle();

  // Pekko's default `preRestart` asks the children to stop and then runs
  // `postStop` (Actor.scala:627-633); the children stop in their own runs,
  // so their `postStop` is not ordered against the parent's, and
  // `postRestart` runs once they have gone (FaultHandling.scala:114 and
  // `finishRecreate`).
  let order = order.lock().unwrap();
  assert_eq!(order.len(), 4, "both children must stop before the parent restarts: {order:?}");
  assert!(order[..3].contains(&"first-child"), "the first child stopped too late: {order:?}");
  assert!(order[..3].contains(&"second-child"), "the second child stopped too late: {order:?}");
  assert!(order[..3].contains(&"parent"), "the parent's post_stop did not run before its restart: {order:?}");
  assert_eq!(order[3], "restarted");
  assert!(children.iter().all(|child| system.is_actor_terminated(child)), "a child survived the default hook");
  assert!(!system.is_actor_terminated(&parent), "the parent must restart rather than stop");
}

#[test]
fn a_kill_restart_without_a_catcher_stops_children_before_post_stop() {
  let order = Arc::new(Mutex::new(Vec::new()));
  let mut system = system("PekkoCustomSpec");
  let root = system.actor_of(Props::new(|| NoOp));
  let parent = system.downgrade().spawn_child(
    &root,
    Props::new({
      let order = Arc::clone(&order);
      move || RecordsRestartOrder { order: Arc::clone(&order), label: "parent" }
    }),
    Some("parent"),
    supervision::SupervisorStrategy::one_for_one(3),
  );
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let order = Arc::clone(&order);
      move || RecordsRestartOrder { order: Arc::clone(&order), label: "child" }
    }),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );

  parent.tell(Kill, root);
  system.run_until_idle();

  // Pekko's default `preRestart` asks the child to stop and then runs
  // `postStop` (Actor.scala:627-633); the child stops in its own run, so its
  // `postStop` is not ordered against the parent's, and `postRestart` runs
  // once it has gone (FaultHandling.scala:114).
  let order = order.lock().unwrap().clone();
  assert_eq!(order.len(), 3, "{order:?}");
  assert!(order[..2].contains(&"child") && order[..2].contains(&"parent"), "{order:?}");
  assert_eq!(order[2], "restarted");
  assert!(system.is_actor_terminated(&child));
  assert!(!system.is_actor_terminated(&parent));
}

struct RestartWithChildTerminationHook {
  notices: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for RestartWithChildTerminationHook {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("restart with a child-terminated hook");
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    let notices = Arc::clone(&self.notices);
    supervision::SupervisorStrategy::one_for_one(3)
      .with_child_terminated(move |_context, child, _siblings| notices.lock().unwrap().push(child.clone()))
  }
}

#[test]
fn default_restart_delivers_child_termination_to_the_restored_parent() {
  let notices = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let notices = Arc::clone(&notices);
    move || RestartWithChildTerminationHook { notices: Arc::clone(&notices) }
  }));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new(|| NoOp),
    Some("child"),
    supervision::SupervisorStrategy::default_strategy(),
  );

  parent.tell("boom", parent.clone());
  system.run_until_idle();

  assert_eq!(*notices.lock().unwrap(), alloc::vec![child.clone()]);
  assert!(system.is_actor_terminated(&child));
  assert!(!system.is_actor_terminated(&parent));
}

struct ChangesBehaviorBeforeRestart;

impl Actor for ChangesBehaviorBeforeRestart {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "restart after installing a behavior in the hook");
    context.sender().tell("initial", context.self_ref());
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.change_behavior(|context, _message| {
      context.sender().tell("old hook", context.self_ref());
      Ok(())
    });
    Ok(())
  }
}

#[test]
fn a_behavior_installed_by_pre_restart_does_not_survive_recreation() {
  let replies = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let observer = system.function_ref("observer", {
    let replies = Arc::clone(&replies);
    move |_sender: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(*text);
      }
    }
  });
  let parent = system.actor_of(Props::new(|| ChangesBehaviorBeforeRestart));

  parent.tell("boom", observer.clone());
  system.run_until_idle();
  parent.tell("ping", observer);
  system.run_until_idle();

  assert_eq!(*replies.lock().unwrap(), alloc::vec!["initial"]);
}

struct KeepsChildrenOnRestart {
  restarts: Arc<AtomicUsize>,
  attempts: Arc<AtomicUsize>,
  received: Arc<Mutex<Vec<&'static str>>>,
  failed_child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for KeepsChildrenOnRestart {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let attempts = Arc::clone(&self.attempts);
    let received = Arc::clone(&self.received);
    let child = context
      .actor_of(
        Props::new(move || FailsStartUntil {
          attempts: Arc::clone(&attempts),
          failures: 1,
          received: Arc::clone(&received),
        }),
        "bob",
      )
      .expect("bob must be available before the failed start");
    *self.failed_child.lock().unwrap() = Some(child);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    strategy_with_a_panicking_decider(FailureKind::Initialization)
  }
}

struct StatefulChild {
  value: usize,
  observations: Arc<Mutex<Vec<(ActorRef, usize)>>>,
}

impl Actor for StatefulChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"increment") => self.value += 1,
      | Some(&"read") => self.observations.lock().unwrap().push((context.self_ref(), self.value)),
      | _ => {},
    };
    Ok(())
  }
}

#[test]
fn an_empty_pre_restart_keeps_the_children_but_the_survivors_are_recreated_after_the_restart() {
  let restarts = Arc::new(AtomicUsize::new(0));
  let attempts = Arc::new(AtomicUsize::new(0));
  let received = Arc::new(Mutex::new(Vec::new()));
  let failed_child = Arc::new(Mutex::new(None));
  let healthy_creations = Arc::new(AtomicUsize::new(0));
  let observations = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let restarts = Arc::clone(&restarts);
    let attempts = Arc::clone(&attempts);
    let received = Arc::clone(&received);
    let failed_child = Arc::clone(&failed_child);
    move || KeepsChildrenOnRestart {
      restarts: Arc::clone(&restarts),
      attempts: Arc::clone(&attempts),
      received: Arc::clone(&received),
      failed_child: Arc::clone(&failed_child),
    }
  }));
  let healthy = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let creations = Arc::clone(&healthy_creations);
      let observations = Arc::clone(&observations);
      move || {
        creations.fetch_add(1, Ordering::SeqCst);
        StatefulChild { value: 0, observations: Arc::clone(&observations) }
      }
    }),
    Some("healthy"),
    supervision::SupervisorStrategy::default_strategy(),
  );
  healthy.tell("increment", parent.clone());
  healthy.tell("read", parent.clone());
  system.run_until_idle();
  assert_eq!(*observations.lock().unwrap(), alloc::vec![(healthy.clone(), 1)]);

  parent.tell("go", parent.clone());
  system.run_until_idle();

  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the parent must restart after its decider fails");
  healthy.tell("read", parent.clone());
  let recovered = failed_child.lock().unwrap().clone().expect("the failed creation returned its child handle");
  recovered.tell("recovered", parent.clone());
  system.run_until_idle();
  // pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala`
  // `finishRecreate` keeps a snapshot of the surviving children (`val survivors = children`,
  // line 280) and restarts every one of them only after the new instance's `postRestart`
  // (`survivors.foreach(child => ... child.restart(cause))`, lines 293-294). A restart
  // builds a fresh behavior, so the healthy child is created again and its state is reset.
  assert_eq!(healthy_creations.load(Ordering::SeqCst), 2, "the surviving healthy child's behavior was recreated");
  assert_eq!(*observations.lock().unwrap(), alloc::vec![(healthy.clone(), 1), (healthy, 0)]);
  assert_eq!(
    *received.lock().unwrap(),
    alloc::vec!["recovered"],
    "the retained child was started by the recreate and handled the message"
  );
  assert_eq!(
    attempts.load(Ordering::SeqCst),
    2,
    "the failed child's start was attempted at spawn and again by the recreate"
  );
  let duplicate = system.executor.spawn_named_child(&parent, Props::new(|| NoOp), "bob");
  assert!(duplicate.is_err(), "a recovered live child must still reserve bob");
}

#[test]
fn a_failed_parent_recreation_does_not_retry_its_uninitialized_child() {
  let creations = Arc::new(AtomicUsize::new(0));
  let restarts = Arc::new(AtomicUsize::new(0));
  let attempts = Arc::new(AtomicUsize::new(0));
  let received = Arc::new(Mutex::new(Vec::new()));
  let failed_child = Arc::new(Mutex::new(None));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let creations = Arc::clone(&creations);
    let restarts = Arc::clone(&restarts);
    let attempts = Arc::clone(&attempts);
    let received = Arc::clone(&received);
    let failed_child = Arc::clone(&failed_child);
    move || {
      assert!(creations.fetch_add(1, Ordering::SeqCst) == 0, "the parent recipe fails on restart");
      KeepsChildrenOnRestart {
        restarts: Arc::clone(&restarts),
        attempts: Arc::clone(&attempts),
        received: Arc::clone(&received),
        failed_child: Arc::clone(&failed_child),
      }
    }
  }));

  parent.tell("go", parent.clone());
  system.run_until_idle();

  let child = failed_child.lock().unwrap().clone().expect("the failed child was allocated");
  assert_eq!(creations.load(Ordering::SeqCst), 2);
  assert_eq!(attempts.load(Ordering::SeqCst), 1, "a failed parent restart must not begin child recovery");
  assert_eq!(restarts.load(Ordering::SeqCst), 0);
  assert!(system.is_actor_terminated(&parent));
  assert!(system.is_actor_terminated(&child));
}

/// Stops itself and then starts a child in the same delivery.
struct StopsThenStartsChild {
  worker: Arc<Mutex<Option<ActorRef>>>,
  self_liveness: Arc<Mutex<Vec<bool>>>,
}

impl Actor for StopsThenStartsChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"go") {
      return Ok(());
    }
    let me = context.self_ref();
    context.stop(&me);
    let worker = context.actor_of(Props::new(|| NoOp), "worker").expect("the worker name must be free");
    *self.worker.lock().unwrap() = Some(worker);
    self.self_liveness.lock().unwrap().push(!context.is_terminated(&me));
    Ok(())
  }
}

#[test]
fn a_stop_requested_before_a_child_starts_still_stops_the_actor() {
  let worker = Arc::new(Mutex::new(None));
  let self_liveness = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("PekkoCustomSpec");
  let actor = system.actor_of(Props::new({
    let worker = Arc::clone(&worker);
    let self_liveness = Arc::clone(&self_liveness);
    move || StopsThenStartsChild { worker: Arc::clone(&worker), self_liveness: Arc::clone(&self_liveness) }
  }));

  actor.tell("go", actor.clone());
  system.run_until_idle();

  assert_eq!(*self_liveness.lock().unwrap(), alloc::vec![true], "the actor was not alive during its delivery");
  assert!(system.is_actor_terminated(&actor), "the stop requested before the nested start was lost");
  let worker = worker.lock().unwrap().clone().expect("the nested start created a child");
  assert!(system.is_actor_terminated(&worker), "the child of the stopped actor is still alive");
}

#[test]
#[should_panic(expected = "cannot create children")]
fn a_weak_named_child_of_a_stopped_parent_is_refused() {
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new(|| NoOp));
  system.stop(&parent);
  // The parent stops in its own run (Pekko's `Terminate`).
  system.run_until_idle();

  system.downgrade().spawn_child(
    &parent,
    Props::new(|| NoOp),
    Some("kid"),
    supervision::SupervisorStrategy::default_strategy(),
  );
}

#[test]
fn a_weak_unnamed_child_of_a_stopped_parent_is_refused() {
  let creations = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new(|| NoOp));
  system.stop(&parent);
  // The parent stops in its own run (Pekko's `Terminate`).
  system.run_until_idle();

  let attempted = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let creations = Arc::clone(&creations);
    system.downgrade().spawn_child(
      &parent,
      Props::new(move || {
        creations.fetch_add(1, Ordering::SeqCst);
        NoOp
      }),
      None,
      supervision::SupervisorStrategy::default_strategy(),
    );
  }));

  assert_eq!(creations.load(Ordering::SeqCst), 0, "the refused request still built the child");
  let payload = attempted.expect_err("a stopped parent must refuse an unnamed weak child");
  let message = payload
    .downcast_ref::<string::String>()
    .map(string::String::as_str)
    .or_else(|| payload.downcast_ref::<&'static str>().copied())
    .unwrap_or_default();
  assert!(message.contains("cannot create children"), "unexpected refusal message: {message}");

  let started = system.actor_of(Props::new(|| NoOp));
  assert!(!system.is_actor_terminated(&started), "the executor refused to start actors after the refused request");
}

#[test]
fn a_stopped_actor_leaves_no_parent_entry_behind() {
  let mut system = with_catcher("PekkoCustomSpec");
  // A default system already holds the guardians' entries because the dead
  // letter listener is a system actor; this test is about the actors it
  // starts and stops itself.
  let baseline_parent_entries = system.executor.parent_entry_count();
  for _ in 0..3 {
    let actor = system.actor_of(Props::new(|| NoOp));
    // The actor registers as a parent in its own run (Pekko's `Create`),
    // and stops in its own run (Pekko's `Terminate`).
    system.run_until_idle();
    system.stop(&actor);
  }
  system.run_until_idle();

  assert_eq!(system.executor.parent_entry_count(), baseline_parent_entries, "the parent registry kept stopped actors");
}

/// Counts its `post_restart` calls so a test can tell a restart from a stop.
struct CountsRestarts {
  post_restarts: Arc<AtomicUsize>,
}

impl Actor for CountsRestarts {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the child");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A parent whose strategy changes between its first and later instances.
struct ChangesStrategyOnRestart {
  strategy: supervision::SupervisorStrategy,
  kid: Arc<Mutex<Option<ActorRef>>>,
  kid_post_restarts: Arc<AtomicUsize>,
}

impl Actor for ChangesStrategyOnRestart {
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let post_restarts = Arc::clone(&self.kid_post_restarts);
    if let Ok(kid) =
      context.actor_of(Props::new(move || CountsRestarts { post_restarts: Arc::clone(&post_restarts) }), "kid")
    {
      *self.kid.lock().unwrap() = Some(kid);
    };
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"panic"), "simulated failure of the parent");
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn a_child_follows_the_strategy_of_its_restarted_parent() {
  let creations = Arc::new(AtomicUsize::new(0));
  let kid = Arc::new(Mutex::new(None));
  let kid_post_restarts = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new({
    let creations = Arc::clone(&creations);
    let kid = Arc::clone(&kid);
    let kid_post_restarts = Arc::clone(&kid_post_restarts);
    move || {
      let creation = creations.fetch_add(1, Ordering::SeqCst);
      let strategy = if creation == 0 {
        supervision::SupervisorStrategy::one_for_one(3)
      } else {
        supervision::SupervisorStrategy::stopping_strategy()
      };
      ChangesStrategyOnRestart { strategy, kid: Arc::clone(&kid), kid_post_restarts: Arc::clone(&kid_post_restarts) }
    }
  }));

  system.run_until_idle();
  let kid_handle = kid.lock().unwrap().clone().expect("the parent created its kid");
  parent.tell("panic", parent.clone());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&parent), "the parent did not restart");
  // The parent's restart keeps the kid, and pekko v2.0.0 `FaultHandling.scala`
  // `finishRecreate` restarts the survivors after the new instance's `postRestart`
  // (lines 293-294), so the kid's `post_restart` runs once here.
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 1, "the kept kid was not restarted with its parent");

  kid_handle.tell("boom", kid_handle.clone());
  system.run_until_idle();

  assert_eq!(
    kid_post_restarts.load(Ordering::SeqCst),
    1,
    "the child used the strategy from before the parent restarted"
  );
  assert!(system.is_actor_terminated(&kid_handle), "the child was not stopped by the new parent strategy");
}

#[test]
fn unlimited_one_for_one_restarts_do_not_spend_a_later_limit() {
  use crate::kernel::actor::supervision::{RestartLimit, RestartWindow, SupervisorStrategy};

  let creations = Arc::new(AtomicUsize::new(0));
  let kid = Arc::new(Mutex::new(None));
  let kid_post_restarts = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("RestartLimitTransition");
  let parent = system.actor_of(Props::new({
    let creations = Arc::clone(&creations);
    let kid = Arc::clone(&kid);
    let kid_post_restarts = Arc::clone(&kid_post_restarts);
    move || {
      let creation = creations.fetch_add(1, Ordering::SeqCst);
      let strategy = if creation == 0 {
        SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      } else {
        SupervisorStrategy::one_for_one(1)
      };
      ChangesStrategyOnRestart { strategy, kid: Arc::clone(&kid), kid_post_restarts: Arc::clone(&kid_post_restarts) }
    }
  }));

  system.run_until_idle();
  let child = kid.lock().unwrap().clone().expect("the parent created its child");
  child.tell("boom", parent.clone());
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 1);

  parent.tell("panic", parent.clone());
  system.run_until_idle();
  assert_eq!(creations.load(Ordering::SeqCst), 2);
  assert!(!system.is_actor_terminated(&child));

  // The parent's restart keeps the kid, and pekko v2.0.0 `FaultHandling.scala`
  // `finishRecreate` restarts the survivors after the new instance's `postRestart`
  // (lines 293-294), so the kid's `post_restart` runs once here as well.
  child.tell("boom", parent.clone());
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 3);
  assert!(!system.is_actor_terminated(&child));

  child.tell("boom", parent);
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 3);
  assert!(system.is_actor_terminated(&child));
}

#[test]
fn unlimited_all_for_one_restarts_do_not_spend_a_later_limit() {
  use crate::kernel::actor::supervision::{RestartLimit, RestartWindow, SupervisorStrategy};

  let creations = Arc::new(AtomicUsize::new(0));
  let kid = Arc::new(Mutex::new(None));
  let kid_post_restarts = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("AllForOneRestartLimitTransition");
  let parent = system.actor_of(Props::new({
    let creations = Arc::clone(&creations);
    let kid = Arc::clone(&kid);
    let kid_post_restarts = Arc::clone(&kid_post_restarts);
    move || {
      let creation = creations.fetch_add(1, Ordering::SeqCst);
      let strategy = if creation == 0 {
        SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      } else {
        SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded)
      };
      ChangesStrategyOnRestart { strategy, kid: Arc::clone(&kid), kid_post_restarts: Arc::clone(&kid_post_restarts) }
    }
  }));

  system.run_until_idle();
  let child = kid.lock().unwrap().clone().expect("the parent created its child");
  child.tell("boom", parent.clone());
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 1);

  parent.tell("panic", parent.clone());
  system.run_until_idle();
  assert_eq!(creations.load(Ordering::SeqCst), 2);
  assert!(!system.is_actor_terminated(&child));

  child.tell("boom", parent.clone());
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 3);
  assert!(!system.is_actor_terminated(&child));

  child.tell("boom", parent);
  system.run_until_idle();
  assert_eq!(kid_post_restarts.load(Ordering::SeqCst), 3);
  assert!(system.is_actor_terminated(&child));
}

/// Starts a child on every start attempt and fails the first attempt after the
/// child is in place, so the retry has to stop that child first.
struct StartsVictimStopperThenFailsOnce {
  attempts: Arc<AtomicUsize>,
  children: Arc<Mutex<Vec<ActorRef>>>,
  victim: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StartsVictimStopperThenFailsOnce {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
    let victim = Arc::clone(&self.victim);
    let child = context.actor_of_with_strategy(
      Props::new(move || StopsVictimWhenItsChildStops { victim: Arc::clone(&victim) }),
      supervision::SupervisorStrategy::default_strategy(),
    );
    self.children.lock().unwrap().push(child);
    assert!(attempt != 1, "simulated initialization failure");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts a leaf in `pre_start` and stops the victim from its child-terminated
/// hook, so stopping this actor moves the executor's cell table.
struct StopsVictimWhenItsChildStops {
  victim: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StopsVictimWhenItsChildStops {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let _ = context.actor_of_with_strategy(Props::new(|| NoOp), supervision::SupervisorStrategy::default_strategy());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
    let victim = Arc::clone(&self.victim);
    supervision::SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, _child, _siblings| {
      if let Some(victim) = victim.lock().unwrap().clone() {
        context.stop(&victim);
      }
    })
  }
}

#[test]
fn a_retried_start_finds_the_cell_again_after_a_child_stop_moves_the_table() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let children = Arc::new(Mutex::new(Vec::new()));
  let victim = Arc::new(Mutex::new(None));
  let mut system = with_catcher("PekkoCustomSpec");
  let parent = system.actor_of(Props::new(|| NoOp));
  let victim_ref = system.actor_of(Props::new(|| NoOp));
  *victim.lock().unwrap() = Some(victim_ref.clone());

  let failing = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let attempts = Arc::clone(&attempts);
      let children = Arc::clone(&children);
      let victim = Arc::clone(&victim);
      move || StartsVictimStopperThenFailsOnce {
        attempts: Arc::clone(&attempts),
        children: Arc::clone(&children),
        victim: Arc::clone(&victim),
      }
    }),
    None,
    supervision::SupervisorStrategy::one_for_one_restarting_initialization_failures(3),
  );
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2, "the failed start was not retried exactly once");
  assert!(!system.is_actor_terminated(&failing), "the second start did not succeed");
  let children = children.lock().unwrap();
  assert_eq!(children.len(), 2, "each attempt should have started its own child");
  assert!(system.is_actor_terminated(&children[0]), "the child of the failed attempt survived the retry");
  assert!(!system.is_actor_terminated(&children[1]), "the child of the retried attempt is not alive");
  assert!(system.is_actor_terminated(&victim_ref), "the stop issued from the child-terminated hook did not happen");
}

#[test]
fn named_top_level_creation_verifies_dispatcher_configuration() {
  let mut system = system("PekkoCustomSpec");
  let props = Props::empty().with_dispatcher("does not exist");

  let named_err = system.actor_of_named(props, "missing-a").expect_err("unknown dispatcher must be refused");
  assert!(matches!(named_err, crate::kernel::actor::error::ActorCreationError::Configuration(_)));
  assert!(named_err.to_string().contains("does not exist"));

  // A refused creation must not reserve the name.
  let created = system.actor_of_named(Props::empty(), "missing-a").expect("refused name stays free");
  assert_eq!(created.path().name(), "missing-a");
}

#[test]
fn named_top_level_creation_applies_router_verification_and_head() {
  use crate::kernel::actor::setup::ActorSystemSetup;
  use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
  use crate::kernel::routing::router_config::PoolKind;
  use crate::kernel::routing::router_config::RouterConfig;

  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: "balancing-dispatcher".to_string(),
    kind: DispatcherKind::Balancing,
  }]);
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("PekkoCustomSpec", Arc::new(ChannelBoundary::new()), setup);

  let bad_router = Props::empty()
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher("balancing-dispatcher"));
  let named_err = system.actor_of_named(bad_router, "bad-router-a").expect_err("balancing router head must be refused");
  assert!(matches!(named_err, crate::kernel::actor::error::ActorCreationError::Configuration(_)));

  // Valid router starts the router head and routes Broadcast(2) messages to both routees.
  let seen = Arc::new(Mutex::new(Vec::new()));
  let router_props = Props::new({
    let seen = Arc::clone(&seen);
    move || Sink { received: Arc::clone(&seen) }
  })
  .with_router(RouterConfig::new(PoolKind::Broadcast, 2));
  let head = system.actor_of_named(router_props, "router-a").expect("valid router starts");
  head.tell("ping", system.dead_letters());
  system.run_until_idle();
  assert_eq!(seen.lock().unwrap().as_slice(), &["ping", "ping"], "BroadcastPool(2) must deliver to both routees");
}

#[test]
fn named_top_level_creation_reuses_name_after_pre_start_stop() {
  let mut system = system("PekkoCustomSpec");
  let first = system.actor_of_named(Props::new(|| StopsItselfInPreStart), "ephemeral").expect("first actor starts");
  // The actor starts, and stops, in its own run (Pekko's `Create`, then
  // the `Terminate` its `pre_start` asked for).
  system.run_until_idle();
  assert!(system.is_actor_terminated(&first), "actor stopped during pre_start");

  let second = system.actor_of_named(Props::empty(), "ephemeral").expect("name must be reusable after pre_start stop");
  assert_ne!(first, second);
  assert_eq!(second.path().name(), "ephemeral");

  system.stop(&second);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&second));

  let third = system.actor_of_named(Props::empty(), "ephemeral").expect("name must be reusable after stop");
  assert_ne!(second, third);
}

#[test]
fn named_top_level_creation_on_terminated_system_returns_error() {
  let mut system = system("PekkoCustomSpec");
  system.terminate();

  let error = system.actor_of_named(Props::empty(), "late").expect_err("terminated system must return Err");
  assert_eq!(error.to_string(), "cannot create children while terminating or terminated");
}

// What the tests of stage 3 read of a system (#252).
impl ActorSystem {
  /// Returns the executor, for a test that looks inside it.
  pub(crate) fn executor_for_test(&self) -> &Executor {
    &self.executor
  }

  /// Runs the scheduler's work whose time has come, as `run_until_idle` does
  /// before it drains the executor.
  pub(crate) fn fire_due_scheduler_tasks_for_test(&self) {
    self.scheduler.fire_due_tasks();
  }
}

#[test]
fn guardian_non_cell_watch_and_function_ref_watch_wait_for_termination() {
  use crate::kernel::actor::FunctionRef;
  let mut system = ActorSystem::new("StoppingGuardian", Arc::new(ChannelBoundary::new()));
  let user = system.dead_letters().path().parent().with_child("user");
  let guardian = system.resolve_actor_ref(&user);
  let child = system.actor_of(Props::empty());
  let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
  let watcher_count = counts.clone();
  let watched = guardian.clone();
  let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, msg: Message| {
    if msg.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
      watcher_count[0].fetch_add(1, Ordering::Relaxed);
    }
  });
  let terminated_count = counts.clone();
  let target = guardian.clone();
  let function = FunctionRef::new(system.function_ref("function", move |_: Option<&ActorRef>, msg: Message| {
    if msg.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &target) {
      terminated_count[1].fetch_add(1, Ordering::Relaxed);
    }
  }));
  system.run_until_idle();
  system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
  assert!(system.run_one());
  assert!(!system.is_actor_terminated(&child));
  system.executor.watch(&watcher, &guardian);
  system.function_ref_watch(&function, &guardian);
  let read = || [counts[0].load(Ordering::Relaxed), counts[1].load(Ordering::Relaxed)];
  let before = read();
  system.run_until_idle();
  assert_eq!((before, read()), ([0, 0], [1, 1]));
}

#[cfg(feature = "test-support")]
#[test]
fn weak_actor_system_dead_letters_from_other_thread_after_actor_stop_while_executor_is_lent() {
  use std::sync::{Barrier, Condvar};

  use super::WeakActorSystem;

  struct CaptureSystemAndStop {
    captured: Arc<Mutex<Option<WeakActorSystem>>>,
  }

  impl Actor for CaptureSystemAndStop {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "stop" {
        *self.captured.lock().unwrap() = Some(context.system());
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      };
      Ok(())
    }
  }

  struct HoldExecutorBorrow {
    entered: Arc<Barrier>,
    release: Arc<(Mutex<bool>, Condvar)>,
  }

  impl Actor for HoldExecutorBorrow {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "hold" {
        self.entered.wait();
        let (lock, cvar) = &*self.release;
        let mut done = lock.lock().unwrap();
        while !*done {
          done = cvar.wait(done).unwrap();
        }
      };
      Ok(())
    }
  }

  struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);

  impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
      let (lock, cvar) = &*self.0;
      let mut done = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      *done = true;
      cvar.notify_all();
    }
  }

  let mut system = system("WeakDeadLettersConcurrentSpec");
  let captured = Arc::new(Mutex::new(None));
  let stopper = system.actor_of(Props::new({
    let captured = Arc::clone(&captured);
    move || CaptureSystemAndStop { captured: Arc::clone(&captured) }
  }));
  stopper.tell("stop", stopper.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&stopper));

  let weak_system = captured.lock().unwrap().take().expect("stopped actor should have captured WeakActorSystem");

  let entered = Arc::new(Barrier::new(2));
  let release = Arc::new((Mutex::new(false), Condvar::new()));
  let holder = system.actor_of(Props::new({
    let entered = Arc::clone(&entered);
    let release = Arc::clone(&release);
    move || HoldExecutorBorrow { entered: Arc::clone(&entered), release: Arc::clone(&release) }
  }));

  let worker_entered = Arc::clone(&entered);
  let worker_release = Arc::clone(&release);
  let worker = thread::spawn(move || {
    let _release_guard = ReleaseOnDrop(worker_release);
    worker_entered.wait();
    let dead_letters = weak_system.dead_letters();
    assert_eq!(dead_letters.path().name(), "deadLetters");
  });

  holder.tell("hold", holder.clone());
  system.run_until_idle();

  if let Err(payload) = worker.join() {
    panic::resume_unwind(payload);
  }
}

#[cfg(feature = "test-support")]
#[test]
#[should_panic(expected = "is gone")]
fn weak_actor_system_dead_letters_panics_after_system_is_dropped() {
  let system = system("WeakDeadLettersDroppedSpec");
  let weak = system.downgrade();
  drop(system);
  let _ = weak.dead_letters();
}

/// Subscribes a recorder of `Debug` events to the system's stream, then
/// subscribes a second reference, and returns the debug texts the recorder saw.
fn subscription_debug_texts(setup: ActorSystemSetup) -> Vec<String> {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let observer = Arc::clone(&seen);
  let mut system = ActorSystem::with_setup("EventStreamDebug", Arc::new(ChannelBoundary::new()), setup);
  let recorder = system.function_ref("recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      observer.lock().unwrap().push(debug.message().expect("a debug event carries a message").to_string());
    }
  });
  let other = system.function_ref("other", |_sender: Option<&ActorRef>, _message: Message| {});
  let stream = system.event_stream();
  let debug_channel = event::EventClass::of::<Debug>();
  assert!(stream.subscribe(Some(recorder), debug_channel));
  let subscribing = format!("subscribing {} to channel", other.path());
  assert!(stream.subscribe(Some(other), crate::kernel::event::EventClass::any()));
  system.run_until_idle();
  let texts = seen.lock().unwrap().iter().filter(|text| text.starts_with(&subscribing)).cloned().collect();
  system.terminate();
  texts
}

/// Pekko `ActorSystemImpl` builds its stream with
/// `new EventStream(this, DebugEventStream)` (ActorSystem.scala:984), so
/// `pekko.actor.debug.event-stream = on` makes the system's own stream
/// publish its subscriptions.
#[test]
fn the_event_stream_debug_setting_makes_the_system_stream_publish_subscriptions() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));

  assert_eq!(subscription_debug_texts(setup).len(), 1);
}

/// Negative control of the case above: with the default settings
/// (`pekko.actor.debug.event-stream = off`, the only behaviour before the
/// setting existed) the system's stream publishes no subscription.
#[test]
fn the_system_stream_publishes_no_subscription_without_the_event_stream_debug_setting() {
  assert!(subscription_debug_texts(ActorSystemSetup::empty()).is_empty());
}

/// A subscriber the unsubscriber watched at its start, which then subscribes
/// again and stops before the executor takes that Register, gets the
/// `watching` record of the Register before the records of its termination
/// (#1429): the executor knows the unsubscriber's notices from its creation,
/// not from the first notice it takes.
#[test]
fn a_subscriber_watched_at_the_unsubscriber_start_dies_after_its_posted_register() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("UnsubscriberStartWatch", Arc::new(ChannelBoundary::new()), setup);
  let stream = EventStream::new(system.downgrade(), true);
  let records = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&records);
  let recorder = system.function_ref("recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      recorded.lock().unwrap().push(debug.message().expect("the event carries a message").to_string());
    }
  });
  let subscriber = system.function_ref("subscriber", |_sender: Option<&ActorRef>, _message: Message| {});
  let debug_channel = event::EventClass::of::<Debug>();
  assert!(stream.subscribe(Some(recorder), debug_channel));
  assert!(stream.subscribe(Some(subscriber.clone()), crate::kernel::event::EventClass::of::<u8>()));
  // The watches of a system start: made at once, with no notice.
  let (unsubscriber, subscribers) = stream.start_unsubscriber_at_system_start();
  Executor::lend(&system.executor, |executor| {
    for watched in &subscribers {
      executor.watch(&unsubscriber, watched);
    }
  });
  assert!(stream.subscribe(Some(subscriber.clone()), crate::kernel::event::EventClass::of::<u16>()));

  system.stop(&subscriber);
  system.run_until_idle();

  let path = subscriber.path().to_string();
  let watching = format!("watching {path} ");
  let unsubscribe = format!("unsubscribe {path} ");
  let records = records.lock().unwrap();
  let position = |prefix: &str| records.iter().position(|record| record.starts_with(prefix));
  let (watching_at, unsubscribe_at) = (position(&watching), position(&unsubscribe));
  assert!(watching_at.is_some() && unsubscribe_at.is_some(), "records: {records:?}");
  assert!(watching_at < unsubscribe_at, "the Terminated overtook the posted Register: {records:?}");
}

/// When the unsubscriber's handling of one held `Terminated` unwinds - a
/// `Debug` subscriber that panics on its record - the deaths held behind it
/// stay held and the next driver hands them over (#1429): the stopped
/// subscriber after it is still taken out of the stream.
#[test]
fn a_panic_on_one_held_death_leaves_the_later_held_deaths_for_the_next_driver() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("HeldDeathPanic", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let records = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&records);
  let recorder = system.function_ref("recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      recorded.lock().unwrap().push(debug.message().expect("the event carries a message").to_string());
    }
  });
  let first = system.function_ref("first", |_sender: Option<&ActorRef>, _message: Message| {});
  let second = system.function_ref("second", |_sender: Option<&ActorRef>, _message: Message| {});
  let trigger = format!("unsubscribe {} ", first.path());
  let panicker = system.function_ref("panicker", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      assert!(!debug.message().is_some_and(|text| text.starts_with(&trigger)), "debug recipient fails");
    }
  });
  let debug_channel = event::EventClass::of::<Debug>();
  assert!(stream.subscribe(Some(recorder), debug_channel));
  assert!(stream.subscribe(Some(panicker), debug_channel));
  system.run_until_idle();
  // Both Registers wait at the boundary when the subscribers stop, so both
  // deaths are held and handed over together after the last Register.
  assert!(stream.subscribe(Some(first.clone()), crate::kernel::event::EventClass::of::<u8>()));
  assert!(stream.subscribe(Some(second.clone()), crate::kernel::event::EventClass::of::<u8>()));
  system.stop(&first);
  system.stop(&second);

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle()));
  assert!(unwound.is_err(), "the Debug subscriber did not panic");
  system.run_until_idle();

  let unsubscribe = format!("unsubscribe {} ", second.path());
  let records = records.lock().unwrap();
  assert!(
    records.iter().any(|record| record.starts_with(&unsubscribe)),
    "the death held behind the panic was lost: {records:?}"
  );
}

/// A death that reaches the unsubscriber while a driver is handing its held
/// deaths over waits behind them (#1429): a `Debug` subscriber that stops a
/// third subscriber on the first record does not start a second release that
/// hands the second death over inside the first one's handling.
#[test]
fn a_death_during_a_release_of_held_deaths_waits_behind_them() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("HeldDeathRelease", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let records = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&records);
  let recorder = system.function_ref("recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      recorded.lock().unwrap().push(debug.message().expect("the event carries a message").to_string());
    }
  });
  let first = system.function_ref("first", |_sender: Option<&ActorRef>, _message: Message| {});
  let second = system.function_ref("second", |_sender: Option<&ActorRef>, _message: Message| {});
  let third = system.function_ref("third", |_sender: Option<&ActorRef>, _message: Message| {});
  let debug_channel = event::EventClass::of::<Debug>();
  assert!(stream.subscribe(Some(recorder), debug_channel));
  assert!(stream.subscribe(Some(third.clone()), crate::kernel::event::EventClass::of::<u16>()));
  let weak = system.downgrade();
  let trigger = format!("unsubscribe {} ", first.path());
  let stopped = third.clone();
  let stopper = system.function_ref("stopper", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      if debug.message().is_some_and(|text| text.starts_with(&trigger)) {
        weak.stop(&stopped);
      }
    }
  });
  assert!(stream.subscribe(Some(stopper), debug_channel));
  system.run_until_idle();
  assert!(stream.subscribe(Some(first.clone()), crate::kernel::event::EventClass::of::<u8>()));
  assert!(stream.subscribe(Some(second.clone()), crate::kernel::event::EventClass::of::<u8>()));
  system.stop(&first);
  system.stop(&second);
  system.run_until_idle();

  let records = records.lock().unwrap();
  let naming = |actor: &ActorRef| {
    let path = format!("{} ", actor.path());
    records.iter().enumerate().filter(move |(_, record)| record.contains(&path)).map(|(at, _)| at)
  };
  let first_last = naming(&first).max();
  let second_first = naming(&second)
    .filter(|&at| !records[at].starts_with("subscribing"))
    .filter(|&at| !records[at].starts_with("watching"))
    .min();
  let third_terminated =
    records.iter().position(|record| record.starts_with(&format!("unsubscribe {} ", third.path())));
  assert!(first_last.is_some() && second_first.is_some() && third_terminated.is_some(), "records: {records:?}");
  assert!(first_last < second_first, "the second death was handed over inside the first one's handling: {records:?}");
  assert!(second_first < third_terminated, "the later death overtook a held one: {records:?}");
}

#[test]
fn log_configuration_publishes_the_settings_at_info_with_the_system_source() {
  use crate::kernel::actor::logging::{Info, LogEvent, LogLevel};
  use crate::kernel::event::EventClass;

  let mut system = system("LogConfiguration");
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = Arc::clone(&seen);
  let probe = system.function_ref("info", move |_: Option<&ActorRef>, message: Message| {
    logs.lock().unwrap().push(message.downcast_ref::<Info>().unwrap().clone());
  });
  assert!(system.event_stream().subscribe(Some(probe), EventClass::of::<Info>()));

  system.log_configuration();
  system.run_until_idle();

  let logs = seen.lock().unwrap();
  assert_eq!(logs.len(), 1);
  assert_eq!(logs[0].level(), LogLevel::Info);
  assert_eq!(logs[0].log_source(), "org.apache.pekko.actor.ActorSystemImpl(LogConfiguration)");
  assert_eq!(logs[0].message(), Some(system.settings().to_string().as_str()));
}

// `ActorSystem.uid` returns `provider.systemUid`, one random `Long` drawn when
// the provider is made (`ActorSystem.scala:862-873`,
// `ActorRefProvider.scala:800-801`): the same value however often it is read,
// and through a non-owning handle as well.
#[test]
fn the_system_uid_is_drawn_once_per_system() {
  let first = ActorSystem::new("UidFirst", Arc::new(ChannelBoundary::new()));
  let second = ActorSystem::new("UidSecond", Arc::new(ChannelBoundary::new()));

  assert_eq!(first.uid(), first.uid());
  assert_eq!(first.downgrade().uid(), first.uid());
  assert_ne!(first.uid(), second.uid());
}

#[test]
fn weak_actor_system_terminate_starts_shutdown_and_returns_same_future() {
  let mut system = system("WeakTerminateDirect");
  let weak = system.downgrade();
  let when_terminated = system.when_terminated();

  let first = weak.terminate();
  let second = weak.terminate();
  system.run_until_idle();

  let first_result = first.result().expect("first future completed").expect("normal termination");
  let second_result = second.result().expect("second future completed").expect("normal termination");
  let wt_result = when_terminated.result().expect("when_terminated completed").expect("normal termination");
  assert_eq!(first_result, wt_result);
  assert_eq!(second_result, wt_result);
  assert!(system.is_terminated());
}

#[test]
fn weak_actor_system_terminate_runs_registered_coordinated_shutdown() {
  let mut system = system("WeakTerminateCoordinated");
  let co = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown registers");
  let ran = Arc::new(AtomicUsize::new(0));
  let ran_task = Arc::clone(&ran);
  co.add_task("before-service-unbind", "weak-terminate-task", move || {
    ran_task.fetch_add(1, Ordering::SeqCst);
    ready(Ok(()))
  })
  .expect("task registers");

  let future = system.downgrade().terminate();
  system.run_until_idle();

  assert_eq!(ran.load(Ordering::SeqCst), 1, "registered coordinated shutdown task must run");
  let reason = co.shutdown_reason().expect("coordinated shutdown must record a reason");
  assert!((&*reason as &dyn Any).is::<ActorSystemTerminateReason>());
  assert!(future.is_completed());
  assert!(system.is_terminated());
}

#[test]
fn weak_actor_system_terminate_skips_coordinated_shutdown_when_disabled_by_settings() {
  let config =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(config).expect("valid coordinated shutdown settings"));
  let mut system = ActorSystem::with_setup("WeakTerminateSkipCoordinated", Arc::new(ChannelBoundary::new()), setup);
  let co = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown registers");
  let ran = Arc::new(AtomicUsize::new(0));
  let ran_task = Arc::clone(&ran);
  co.add_task("before-service-unbind", "skipped-task", move || {
    ran_task.fetch_add(1, Ordering::SeqCst);
    ready(Ok(()))
  })
  .expect("task registers");

  let future = system.downgrade().terminate();
  system.run_until_idle();

  assert_eq!(ran.load(Ordering::SeqCst), 0, "coordinated shutdown must not run when disabled by settings");
  assert!(co.shutdown_reason().is_none());
  assert!(future.is_completed());
  assert!(system.is_terminated());
}

#[test]
fn weak_actor_system_terminate_creates_and_runs_default_coordinated_shutdown_when_unregistered() {
  let mut system = system("WeakTerminateDefaultCoordinated");
  assert!(!system.has_extension(&CoordinatedShutdownId));

  let future = system.downgrade().terminate();
  system.run_until_idle();

  assert!(
    system.has_extension(&CoordinatedShutdownId),
    "WeakActorSystem::terminate must publish default CoordinatedShutdown"
  );
  let co = system.extension(&CoordinatedShutdownId).expect("default CoordinatedShutdown must be registered");
  let reason = co.shutdown_reason().expect("default CoordinatedShutdown must run and record a reason");
  assert!((&*reason as &dyn Any).is::<ActorSystemTerminateReason>());
  assert!(future.is_completed());
  assert!(system.is_terminated());
}

#[test]
fn weak_actor_system_terminate_does_not_create_coordinated_shutdown_when_disabled_by_settings() {
  let config =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(config).expect("valid coordinated shutdown settings"));
  let mut system =
    ActorSystem::with_setup("WeakTerminateDisabledUnregistered", Arc::new(ChannelBoundary::new()), setup);
  assert!(!system.has_extension(&CoordinatedShutdownId));

  let future = system.downgrade().terminate();
  system.run_until_idle();

  assert!(
    !system.has_extension(&CoordinatedShutdownId),
    "WeakActorSystem::terminate must not create CoordinatedShutdown when disabled"
  );
  let co = system.register_extension(&CoordinatedShutdownId).expect("CoordinatedShutdown registers afterwards");
  assert!(co.shutdown_reason().is_none());
  assert!(future.is_completed());
  assert!(system.is_terminated());
}

#[test]
fn weak_actor_system_terminate_publishes_and_runs_coordinated_shutdown_while_registration_in_progress() {
  let mut system = system("WeakTerminateCoordinatedCreating");
  let weak = system.downgrade();
  let mut future = None;

  let co = weak
    .register_extension_with(&CoordinatedShutdownId, |inner_weak| {
      future = Some(inner_weak.terminate());
      Err(ExtensionError::new("Test", "superseded by weak terminate"))
    })
    .expect("weak terminate publishes ready coordinator while registration is in progress");
  system.run_until_idle();

  let reason = co.shutdown_reason().expect("published coordinated shutdown must run");
  assert!((&*reason as &dyn Any).is::<ActorSystemTerminateReason>());
  assert!(future.expect("terminate returned future").is_completed());
  assert!(system.is_terminated());
}
