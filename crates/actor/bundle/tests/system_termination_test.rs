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

// Regression tests of #271 (docs/design/issue-271-terminate-hooks.md,
// section 5): ending the system runs the same stop of each actor as stopping
// it alone. These are not ports of Pekko cases and are not counted in the
// ledger. The expected sequences are the promises of Pekko v2.0.0:
//
// - An actor stops its children and waits for them
//   (dungeon/FaultHandling.scala:180-211), then runs `postStop`, stops its
//   function refs, and tells its parent and its watchers (:247-266).
// - The system guardian watches the user guardian, and the root guardian
//   watches the system guardian (ActorRefProvider.scala:346-377, :620-627).
//
// A guardian watch that stays until the guardian ends comes from #431 and
// #441 (PR #472). The tests that watch a guardian need that change.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, RejectedExecutionError, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{
  Error, EventSink, Info, InitializeLogger, LogEvent, LogLevel, LoggerInitialized,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter,
  system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
  Actor, ActorContext, FunctionRef, Kill, PoisonPill, Props, Terminated, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};

/// A record kept outside every system, so ending a system cannot empty it.
use core::any::{Any, TypeId};
use core::mem;
use core::slice;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("the log").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("the log").clone()
  }
}

/// Starts its named children and records its own `post_stop`.
struct Node {
  name: &'static str,
  children: &'static [&'static str],
  log: Log,
}

impl Actor for Node {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for &child in self.children {
      context.actor_of(node(child, &[], &self.log), child).expect("the child name is free");
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("post_stop:{}", self.name));
    Ok(())
  }
}

fn node(name: &'static str, children: &'static [&'static str], log: &Log) -> Props {
  let log = log.clone();
  Props::new(move || Node { name, children, log: log.clone() })
}

struct NoCatcherBoundary {
  inner: ChannelBoundary,
}

impl ShardBoundary for NoCatcherBoundary {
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

  fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn new_system_without_catcher(name: &str) -> ActorSystem {
  let boundary = Arc::new(NoCatcherBoundary { inner: ChannelBoundary::new() });
  ActorSystem::with_setup(name, boundary, ActorSystemSetup::empty())
}

fn start(system: &mut ActorSystem, name: &'static str, children: &'static [&'static str], log: &Log) -> ActorRef {
  system.actor_of_named(node(name, children, log), name).expect("the name is free")
}

fn child_of(system: &ActorSystem, parent: &ActorRef, name: &str) -> ActorRef {
  let child = system.resolve_actor_ref(&parent.path().with_child(name));
  assert!(!system.is_actor_terminated(&child), "{name} runs");
  child
}

/// Starts a function reference below `/system` that records each message its
/// handler takes.
fn system_function_ref(system: &mut ActorSystem, log: &Log) -> ActorRef {
  let log = log.clone();
  system.function_ref("holder", move |_: Option<&ActorRef>, _: Message| log.push("handler:holder"))
}

/// Starts a real actor below `parent`.
fn start_below(system: &ActorSystem, parent: &ActorRef, name: &'static str, log: &Log) -> ActorRef {
  system
    .downgrade()
    .try_spawn_child(parent, node(name, &[], log), Some(name), SupervisorStrategy::default_strategy())
    .expect("the live parent takes a child")
}

/// Returns the user, system, and root guardians with the labels the log uses.
fn guardians(system: &ActorSystem) -> Vec<(ActorRef, &'static str)> {
  let root = system.dead_letters().path().parent();
  vec![
    (system.resolve_actor_ref(&root.with_child("user")), "user"),
    (system.resolve_actor_ref(&root.with_child("system")), "system"),
    (system.resolve_actor_ref(&root), "root"),
  ]
}

/// Starts a function reference in `system` that records each `Terminated` under
/// the label of its target, and each text it takes as a reply.
fn recorder(system: &mut ActorSystem, log: &Log, labels: Vec<(ActorRef, &'static str)>) -> ActorRef {
  let log = log.clone();
  system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let label = labels.iter().find(|(target, _)| target == terminated.target()).map_or("unknown", |(_, label)| label);
      log.push(format!("terminated:{label}"));
    } else if let Some(reply) = message.downcast_ref::<&'static str>() {
      log.push(format!("reply:{reply}"));
    }
  })
}

/// Watches the three guardians of `system` from a second system, whose function
/// reference stays open while `system` ends. The notice reaches it at the point
/// the guardian sends it, so one log holds the hooks and the notices in order.
/// The returned system has to be kept for as long as the log is written.
fn watch_guardians_from_outside(system: &mut ActorSystem, log: &Log) -> ActorSystem {
  let guardians = guardians(system);
  let mut outside = new_system("Outside");
  let watcher = recorder(&mut outside, log, guardians.clone());
  for (guardian, _) in &guardians {
    system.watch(&watcher, guardian);
  }
  outside
}

fn assert_family_stopped_children_first(log: &Log) {
  let entries = log.entries();
  assert!(
    entries == ["post_stop:a", "post_stop:b", "post_stop:parent"]
      || entries == ["post_stop:b", "post_stop:a", "post_stop:parent"],
    "each post_stop runs once, both children before the parent: {entries:?}"
  );
}

// Section 5, row 1. "An Actor" must "invoke preRestart, preStart, postRestart
// when using OneForOneStrategy" (ActorLifeCycleSpec.scala:61-80) ends with one
// `postStop` of the last instance and then silence.
#[test]
fn terminate_runs_post_stop_once_from_children_to_parent() {
  let log = Log::default();
  let mut system = new_system("TerminateFamily");
  start(&mut system, "parent", &["a", "b"], &log);
  system.run_until_idle();
  assert!(log.entries().is_empty());

  system.terminate_and_run();

  assert_family_stopped_children_first(&log);
  assert!(system.is_terminated());
  let after_first_call = log.entries();
  system.terminate_and_run();
  drop(system);
  assert_eq!(log.entries(), after_first_call);
}

// Section 5, row 1, without the explicit call.
#[test]
fn drop_without_terminate_runs_post_stop_from_children_to_parent() {
  let log = Log::default();
  let mut system = new_system("DropFamily");
  start(&mut system, "parent", &["a", "b"], &log);
  system.run_until_idle();
  assert!(log.entries().is_empty());

  drop(system);

  assert_family_stopped_children_first(&log);
}

// Section 5, row 1, through the other entry: stopping the parent alone. Ending
// the system afterwards runs no hook again.
#[test]
fn individual_stop_runs_post_stop_once_from_children_to_parent() {
  let log = Log::default();
  let mut system = new_system("StopFamily");
  let parent = start(&mut system, "parent", &["a", "b"], &log);
  system.run_until_idle();
  assert!(log.entries().is_empty());

  system.stop(&parent);
  system.run_until_idle();

  assert_family_stopped_children_first(&log);
  let after_stop = log.entries();
  system.stop(&parent);
  system.run_until_idle();
  system.terminate_and_run();
  drop(system);
  assert_eq!(log.entries(), after_stop);
}

/// Starts a child that stays and a child that has already been stopped alone,
/// both below a user actor and below `/system`, and returns a system function
/// reference.
fn two_branches_with_stopped_children(system: &mut ActorSystem, log: &Log) -> ActorRef {
  let worker = start(system, "worker", &["kept", "gone"], log);
  let holder = system_function_ref(system, log);
  let guardian = system_guardian(system);
  start_below(system, &guardian, "system_kept", log);
  let system_gone = start_below(system, &guardian, "system_gone", log);
  system.run_until_idle();
  let gone = child_of(system, &worker, "gone");
  system.stop(&gone);
  system.run_until_idle();
  system.stop(&system_gone);
  system.run_until_idle();
  assert_eq!(log.entries(), ["post_stop:gone", "post_stop:system_gone"]);
  holder
}

// Section 5, row 3: the user branch ends before the system branch, the actors
// that had stopped run no hook again, and a closed function ref takes nothing.
#[test]
fn terminate_stops_the_user_branch_before_the_system_branch() {
  let log = Log::default();
  let mut system = new_system("Branches");
  let holder = two_branches_with_stopped_children(&mut system, &log);

  system.terminate_and_run();

  let expected =
    ["post_stop:gone", "post_stop:system_gone", "post_stop:kept", "post_stop:worker", "post_stop:system_kept"];
  assert_eq!(log.entries(), expected);
  holder.tell("late", system.dead_letters());
  assert_eq!(log.entries(), expected);
}

// Section 5, row 3, with the guardians watched (needs #431/#441): the last user
// hook, the user guardian, the hook of the live system cell, the system
// guardian, then the root guardian. "An ActorSystem" must "return isTerminated
// status correctly" (ActorSystemSpec.scala:253-264) takes the end of the root
// guardian as the end of the system.
#[test]
fn terminate_notifies_each_guardian_after_its_branch_hooks() {
  let log = Log::default();
  let mut system = new_system("GuardianOrder");
  let holder = two_branches_with_stopped_children(&mut system, &log);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  assert_eq!(log.entries(), ["post_stop:gone", "post_stop:system_gone"], "a running guardian sends no notice yet");

  system.terminate_and_run();

  let expected = [
    "post_stop:gone",
    "post_stop:system_gone",
    "post_stop:kept",
    "post_stop:worker",
    "terminated:user",
    "post_stop:system_kept",
    "terminated:system",
    "terminated:root",
  ];
  assert_eq!(log.entries(), expected);
  holder.tell("late", system.dead_letters());
  assert_eq!(log.entries(), expected);
}

/// Starts an actor with one child below `/system`, and stops the actor alone. Its
/// stop still waits to run.
fn stop_a_system_actor_alone(system: &mut ActorSystem, log: &Log) {
  let holder = start_below(system, &system_guardian(system), "holder", log);
  start_below(system, &holder, "orphan", log);
  system.run_until_idle();
  system.stop(&holder);
  assert!(!system.is_actor_terminated(&holder), "the actor has not handled its stop");
  assert!(log.entries().is_empty(), "nobody has stopped yet: {:?}", log.entries());
}

// Section 5, row 4: an actor that was stopped alone, and its child, still stop
// the ordinary way when the system ends.
#[test]
fn terminate_runs_the_post_stop_of_an_actor_stopped_alone_and_of_its_child() {
  let log = Log::default();
  let mut system = new_system("OrphanHook");
  stop_a_system_actor_alone(&mut system, &log);

  system.terminate_and_run();

  assert_eq!(log.entries(), ["post_stop:orphan", "post_stop:holder"]);
}

// Section 5, row 4, with the system guardian watched (needs #431/#441): the
// system guardian ends only after both.
#[test]
fn system_guardian_waits_for_an_actor_stopped_alone_and_for_its_child() {
  let log = Log::default();
  let mut system = new_system("OrphanOrder");
  let (system_guardian, label) = guardians(&system).swap_remove(1);
  let mut outside = new_system("Outside");
  let watcher = recorder(&mut outside, &log, vec![(system_guardian.clone(), label)]);
  system.watch(&watcher, &system_guardian);
  stop_a_system_actor_alone(&mut system, &log);

  system.terminate_and_run();

  assert_eq!(log.entries(), ["post_stop:orphan", "post_stop:holder", "terminated:system"]);
}

type HeldRef = Arc<Mutex<Option<FunctionRef>>>;

fn held(reference: &HeldRef) -> FunctionRef {
  reference.lock().expect("the slot").clone().expect("the actor created the ref")
}

/// Creates a function reference, in `pre_start` or in `post_stop`, and tells it
/// once from `post_stop`.
struct TellsItsRef {
  create_in_post_stop: bool,
  reference: HeldRef,
  log: Log,
}

impl TellsItsRef {
  fn create_ref(&self, context: &mut ActorContext<'_>) {
    let log = self.log.clone();
    let reference = context.add_function_ref(move |_: Option<&ActorRef>, _: Message| log.push("handler"));
    *self.reference.lock().expect("the slot") = Some(reference);
  }
}

impl Actor for TellsItsRef {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if !self.create_in_post_stop {
      self.create_ref(context);
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push("post_stop:enter");
    if self.create_in_post_stop {
      self.create_ref(context);
    }
    held(&self.reference).tell("from post_stop", context.self_ref());
    self.log.push("post_stop:return");
    Ok(())
  }
}

fn start_teller(system: &mut ActorSystem, create_in_post_stop: bool, log: &Log) -> (ActorRef, HeldRef) {
  let reference = HeldRef::default();
  let props = Props::new({
    let reference = reference.clone();
    let log = log.clone();
    move || TellsItsRef { create_in_post_stop, reference: reference.clone(), log: log.clone() }
  });
  let actor = system.actor_of(props);
  system.run_until_idle();
  assert!(log.entries().is_empty());
  (actor, reference)
}

/// The handler runs inside the hook, and a later message never reaches it.
fn assert_ref_closed_after_post_stop(system: &ActorSystem, reference: &HeldRef, log: &Log) {
  let expected = ["post_stop:enter", "handler", "post_stop:return"];
  assert_eq!(log.entries(), expected);
  held(reference).tell("late", system.dead_letters());
  assert_eq!(log.entries(), expected);
}

// Section 5, row 5. "A FunctionRef" created by a toplevel actor must
// "terminate when their parent terminates" (FunctionRefSpec.scala:89-94), and
// the end comes after the parent's `postStop` (FaultHandling.scala:254-266;
// dungeon/Children.scala:81-95, :115-120).
#[test]
fn post_stop_reaches_its_own_function_ref_on_individual_stop() {
  let log = Log::default();
  let mut system = new_system("HookRefStop");
  let (actor, reference) = start_teller(&mut system, false, &log);

  system.stop(&actor);
  system.run_until_idle();

  assert_ref_closed_after_post_stop(&system, &reference, &log);
}

struct OwnsFunctionRef {
  _lifetime: Arc<()>,
}

impl Actor for OwnsFunctionRef {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.add_function_ref(|_, _| {});
    Ok(())
  }
}

fn assert_parent_stop_completes(mut system: ActorSystem, panic_in_callback: bool) {
  let errors = ErrorRecorder::installed_on(&system);
  let lifetime = Arc::new(Mutex::new(Weak::new()));
  // Only the actor owns the lifetime marker. The factory and the test keep a weak reference.
  let parent = system.actor_of(Props::new({
    let observed_lifetime = lifetime.clone();
    move || {
      let lifetime = Arc::new(());
      *observed_lifetime.lock().expect("the lifetime slot") = Arc::downgrade(&lifetime);
      OwnsFunctionRef { _lifetime: lifetime }
    }
  }));
  system.run_until_idle();
  assert!(lifetime.lock().expect("the lifetime slot").upgrade().is_some());

  let notices = Arc::new(AtomicUsize::new(0));
  let watcher = system.function_ref("parent-watcher", {
    let parent_path = parent.path();
    let notices = notices.clone();
    move |_, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target().path() == parent_path) {
        notices.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  system.watch(&watcher, &parent);
  let callback_entered = Arc::new(AtomicBool::new(false));
  let payload = Arc::new(());
  system.downgrade().on_termination({
    let parent_path = parent.path();
    let callback_entered = callback_entered.clone();
    move |stopped| {
      if stopped.path().parent() == parent_path {
        callback_entered.store(true, Ordering::SeqCst);
        if panic_in_callback {
          panic::panic_any(payload.clone());
        }
      }
    }
  });
  let parent_callbacks = Arc::new(AtomicUsize::new(0));
  let parent_callback_during_unwind = Arc::new(AtomicBool::new(false));
  system.downgrade().on_termination({
    let parent_path = parent.path();
    let parent_callbacks = parent_callbacks.clone();
    let parent_callback_during_unwind = parent_callback_during_unwind.clone();
    move |stopped| {
      if stopped.path() == parent_path {
        parent_callbacks.fetch_add(1, Ordering::SeqCst);
        parent_callback_during_unwind.fetch_or(thread::panicking(), Ordering::SeqCst);
      }
    }
  });
  system.run_until_idle();
  assert_eq!(notices.load(Ordering::SeqCst), 0);
  assert_eq!(parent_callbacks.load(Ordering::SeqCst), 0);

  system.stop(&parent);
  drop(parent);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
  assert!(callback_entered.load(Ordering::SeqCst), "the owned ref callback must be exercised");
  // A callback panic is reported, never raised to the caller (#578).
  outcome.expect("the stop must return normally");
  let expected_reports = if panic_in_callback { vec![dispatcher_report::<Arc<()>>(None)] } else { Vec::new() };
  assert_eq!(errors.take(), expected_reports, "a callback panic is reported once");
  // Observe before another executor lend can shut the system down and drop the actor.
  let notices_received = notices.load(Ordering::SeqCst);
  let callbacks_run = parent_callbacks.load(Ordering::SeqCst);
  let parent_dropped = lifetime.lock().expect("the lifetime slot").upgrade().is_none();
  let callback_during_unwind = parent_callback_during_unwind.load(Ordering::SeqCst);
  assert_eq!(
    (notices_received, callbacks_run, parent_dropped, callback_during_unwind),
    (1, 1, true, false),
    "(parent Terminated received, parent callbacks run, parent actor dropped, callback ran during unwind)"
  );
}

fn owned_ref_stop_system_with_catcher() -> ActorSystem {
  ActorSystem::with_failure_catcher("OwnedRefParentStop", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher))
}

#[test]
fn issue637_parent_stop_completes_after_owned_ref_callback_returns() {
  assert_parent_stop_completes(new_system("OwnedRefParentStop"), false);
  assert_parent_stop_completes(owned_ref_stop_system_with_catcher(), false);
}

#[test]
fn issue637_parent_stop_completes_after_owned_ref_callback_panics_with_catcher() {
  assert_parent_stop_completes(owned_ref_stop_system_with_catcher(), true);
}

#[test]
fn issue637_parent_stop_completes_after_owned_ref_callback_panics_without_catcher() {
  assert_parent_stop_completes(new_system("OwnedRefParentStop"), true);
}

/// Creates two function references, `first` then `second`, and keeps their handles.
struct OwnsTwoFunctionRefs {
  owned: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for OwnsTwoFunctionRefs {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let first = context.add_function_ref(|_, _| {});
    let second = context.add_function_ref(|_, _| {});
    let mut owned = self.owned.lock().expect("the owned slot");
    owned.push(first.as_actor_ref());
    owned.push(second.as_actor_ref());
    Ok(())
  }
}

/// Creates a function reference that counts the `Terminated` of `second`, and
/// hands it out through `slot`.
struct HoldsFunctionWatcher {
  second: ActorRef,
  notices: Arc<AtomicUsize>,
  slot: Arc<Mutex<Option<FunctionRef>>>,
}

impl Actor for HoldsFunctionWatcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let second = self.second.clone();
    let notices = self.notices.clone();
    let watcher = context.add_function_ref(move |_, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &second) {
        notices.fetch_add(1, Ordering::SeqCst);
      }
    });
    *self.slot.lock().expect("the watcher slot") = Some(watcher);
    Ok(())
  }
}

/// Stops a parent that owns `first` and `second`. When `stop_second_from_callback`
/// holds, the termination callback of `first` stops `second` on the same call
/// stack, before the parent's own stop reaches `second`.
///
/// Returns the callback log, the `Terminated` count an ordinary watcher of
/// `second` got, and the count a function reference watching `second` through
/// `function_ref_watch` got. The latter registration stays after the notice,
/// so a second end of `second` would reach it again.
fn stop_parent_of_two_function_refs(stop_second_from_callback: bool) -> (Vec<String>, usize, usize) {
  let mut system = new_system("OwnedRefStopOnce");
  let owned = Arc::new(Mutex::new(Vec::new()));
  let parent = system.actor_of(Props::new({
    let owned = owned.clone();
    move || OwnsTwoFunctionRefs { owned: owned.clone() }
  }));
  system.run_until_idle();
  let (first, second) = {
    let owned = owned.lock().expect("the owned slot");
    assert_eq!(owned.len(), 2, "the parent creates both references in pre_start");
    (owned[0].clone(), owned[1].clone())
  };

  let notices = Arc::new(AtomicUsize::new(0));
  let watcher = system.function_ref("second-watcher", {
    let second = second.clone();
    let notices = notices.clone();
    move |_, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &second) {
        notices.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  system.watch(&watcher, &second);

  let function_notices = Arc::new(AtomicUsize::new(0));
  let function_watcher = Arc::new(Mutex::new(None));
  system.actor_of(Props::new({
    let second = second.clone();
    let function_notices = function_notices.clone();
    let function_watcher = function_watcher.clone();
    move || HoldsFunctionWatcher {
      second: second.clone(),
      notices: function_notices.clone(),
      slot: function_watcher.clone(),
    }
  }));
  system.run_until_idle();
  let function_watcher = function_watcher.lock().expect("the watcher slot").clone().expect("the watcher reference");
  system.function_ref_watch(&function_watcher, &second);

  let log = Log::default();
  let weak = system.downgrade();
  system.downgrade().on_termination({
    let log = log.clone();
    let (first, second) = (first, second.clone());
    move |stopped| {
      if stopped == &first {
        log.push("first ended");
        if stop_second_from_callback {
          weak.stop(&second);
        }
      } else if stopped == &second {
        log.push("second ended");
      }
    }
  });
  system.run_until_idle();

  system.stop(&parent);
  system.run_until_idle();
  (log.entries(), notices.load(Ordering::SeqCst), function_notices.load(Ordering::SeqCst))
}

// #637, control: the parent's stop ends each owned reference once.
#[test]
fn issue637_parent_stop_ends_each_owned_function_ref_once() {
  assert_eq!(
    stop_parent_of_two_function_refs(false),
    (vec!["first ended".to_string(), "second ended".to_string()], 1, 1)
  );
}

// #637: Pekko's `FunctionRef.stop` tells its watchers only on the first stop,
// since `sendTerminated` empties `_watchedBy` (`ActorRef.scala:899-927`,
// `:958-964`), and `stopFunctionRefs` calls `stop` on every reference it took
// (`dungeon/Children.scala:115-119`). A reference that a termination callback
// already stopped must not end a second time when the parent's stop reaches it.
#[test]
fn issue637_owned_function_ref_stopped_from_a_sibling_callback_ends_once() {
  assert_eq!(
    stop_parent_of_two_function_refs(true),
    (vec!["first ended".to_string(), "second ended".to_string()], 1, 1)
  );
}

/// Counts the messages it receives.
struct CountsMessages {
  received: Arc<AtomicUsize>,
}

impl Actor for CountsMessages {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Returns whether `system` still runs a newly spawned actor's message.
fn still_runs_messages(system: &mut ActorSystem) -> bool {
  let received = Arc::new(AtomicUsize::new(0));
  let counter = system.actor_of(Props::new({
    let received = received.clone();
    move || CountsMessages { received: received.clone() }
  }));
  counter.tell("ping", system.dead_letters());
  system.run_until_idle();
  !system.is_terminated() && received.load(Ordering::SeqCst) == 1
}

/// The log source of Pekko's default dispatcher, whose `reportFailure`
/// publishes a termination callback's failure (`AbstractDispatcher.scala:220-224`).
const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";

/// One `Error` event the system published.
#[derive(Debug, PartialEq, Eq)]
struct ReportedError {
  source: String,
  message: Option<String>,
  cause_type: Option<TypeId>,
}

/// Records every `Error` event the system publishes.
#[derive(Clone, Default)]
struct ErrorRecorder(Arc<Mutex<Vec<ReportedError>>>);

impl ErrorRecorder {
  fn installed_on(system: &ActorSystem) -> Self {
    let recorder = Self::default();
    system.set_event_sink(Arc::new(recorder.clone()));
    recorder
  }

  fn take(&self) -> Vec<ReportedError> {
    mem::take(&mut *self.0.lock().expect("the recorded errors"))
  }
}

impl EventSink for ErrorRecorder {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.0.lock().expect("the recorded errors").push(ReportedError {
        source: event.log_source().to_string(),
        message: event.message().map(str::to_string),
        cause_type: event.cause_type_id(),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The report Pekko's dispatcher publishes for a callback that threw `T`:
/// `reportFailure` logs `Error(t, getClass.getName, getClass, t.getMessage)`
/// (`AbstractDispatcher.scala:220-224`).
fn dispatcher_report<T: 'static>(message: Option<&str>) -> ReportedError {
  ReportedError {
    source: DISPATCHER_LOG_SOURCE.to_string(),
    message: message.map(str::to_string),
    cause_type: Some(TypeId::of::<T>()),
  }
}

// #637, #578: a termination callback that panics does not cut the parent's stop
// short. `finishTerminate` runs its `try`/`finally` chain to the end before
// the exception leaves (`dungeon/FaultHandling.scala:247-276`), and Pekko
// promises that a function reference ends with its parent and that each
// watcher is told once. So the sibling `second` still ends, the other
// callback on the failed notice still runs, and the notice of `extra`, which
// the failing callback queued by stopping it, still runs. The failure never
// reaches the caller that drove the stop: Pekko runs each callback through
// `Future.andThen`, which hands what it throws to the dispatcher's
// `reportFailure` (`ActorSystem.scala:1351`, `AbstractDispatcher.scala:220-224`),
// so the system publishes one `Error` instead (#578). The failure is not fatal
// to the system.
#[test]
fn issue637_a_panicking_termination_callback_leaves_every_other_notice_and_the_system_running() {
  let mut system = owned_ref_stop_system_with_catcher();
  let errors = ErrorRecorder::installed_on(&system);
  let owned = Arc::new(Mutex::new(Vec::new()));
  let parent = system.actor_of(Props::new({
    let owned = owned.clone();
    move || OwnsTwoFunctionRefs { owned: owned.clone() }
  }));
  system.run_until_idle();
  let (first, second) = {
    let owned = owned.lock().expect("the owned slot");
    (owned[0].clone(), owned[1].clone())
  };
  let extra = system.function_ref("extra", |_, _| {});

  let function_notices = Arc::new(AtomicUsize::new(0));
  let function_watcher = Arc::new(Mutex::new(None));
  system.actor_of(Props::new({
    let second = second.clone();
    let function_notices = function_notices.clone();
    let function_watcher = function_watcher.clone();
    move || HoldsFunctionWatcher {
      second: second.clone(),
      notices: function_notices.clone(),
      slot: function_watcher.clone(),
    }
  }));
  system.run_until_idle();
  let function_watcher = function_watcher.lock().expect("the watcher slot").clone().expect("the watcher reference");
  system.function_ref_watch(&function_watcher, &second);

  let payload = Arc::new(());
  let weak = system.downgrade();
  system.downgrade().on_termination({
    let (first, extra, payload) = (first.clone(), extra.clone(), payload);
    move |stopped| {
      if stopped == &first {
        weak.stop(&extra);
        panic::panic_any(payload.clone());
      }
    }
  });
  let log = Log::default();
  system.downgrade().on_termination({
    let log = log.clone();
    let names = [(first, "first"), (second.clone(), "second"), (extra, "extra"), (parent.clone(), "parent")];
    move |stopped| {
      if let Some((_, name)) = names.iter().find(|(reference, _)| reference == stopped) {
        log.push(*name);
      }
    }
  });
  system.run_until_idle();

  system.stop(&parent);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
  assert!(outcome.is_ok(), "the callback's panic must not reach the caller");
  assert_eq!(errors.take(), [dispatcher_report::<Arc<()>>(None)], "the failure is reported once");
  assert_eq!(log.entries(), ["first", "extra", "second", "parent"]);
  assert_eq!(function_notices.load(Ordering::SeqCst), 1);
  assert!(still_runs_messages(&mut system), "a failed termination callback must not end the system");
}

// #637, #578: the same holds for a top-level function reference that the
// system stops directly, where no mailbox run surrounds the callback: the
// callback registered after the failing one still runs, the stop returns, and
// the failure is reported once.
#[test]
fn issue637_a_panicking_callback_on_a_direct_stop_ends_the_reference_once() {
  let mut system = owned_ref_stop_system_with_catcher();
  let errors = ErrorRecorder::installed_on(&system);
  let streamed = Log::default();
  let listener = system.function_ref("error-listener", {
    let streamed = streamed.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>().filter(|error| error.log_source() == DISPATCHER_LOG_SOURCE) {
        streamed.push(error.message().unwrap_or_default());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let reference = system.function_ref("direct", |_, _| {});
  let notices = Arc::new(AtomicUsize::new(0));
  let watcher = system.function_ref("direct-watcher", {
    let reference = reference.clone();
    let notices = notices.clone();
    move |_, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &reference) {
        notices.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  system.watch(&watcher, &reference);
  let calls = Arc::new(AtomicUsize::new(0));
  system.downgrade().on_termination({
    let (reference, calls) = (reference.clone(), calls.clone());
    move |stopped| {
      if stopped == &reference {
        calls.fetch_add(1, Ordering::SeqCst);
        panic!("direct stop callback");
      }
    }
  });
  let after = Arc::new(AtomicUsize::new(0));
  system.downgrade().on_termination({
    let (reference, after) = (reference.clone(), after.clone());
    move |stopped| {
      if stopped == &reference {
        after.fetch_add(1, Ordering::SeqCst);
      }
    }
  });

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| system.stop(&reference)));
  assert!(outcome.is_ok(), "the callback's panic must not reach the caller of stop");
  assert_eq!(
    errors.take(),
    [dispatcher_report::<&str>(Some("direct stop callback"))],
    "the failure is reported once, with its message"
  );
  system.run_until_idle();
  assert_eq!(streamed.entries(), ["direct stop callback"], "the event stream gets the report once");
  system.stop(&reference);
  system.run_until_idle();
  assert_eq!(
    (calls.load(Ordering::SeqCst), after.load(Ordering::SeqCst), notices.load(Ordering::SeqCst)),
    (1, 1, 1),
    "(failing callback runs, the next callback runs, watcher notices)"
  );
  assert!(still_runs_messages(&mut system), "a failed termination callback must not end the system");
}

// #578: a `registerOnTermination` callback that panics does not stop the
// others, and the call that drives the end returns. Pekko chains each callback
// with `Future.andThen` on the system dispatcher (`ActorSystem.scala:1031`,
// `:1335-1363`), which hands what a callback throws to `reportFailure`, and
// that publishes one `Error` (`AbstractDispatcher.scala:220-224`).
#[test]
fn issue578_a_panicking_system_termination_callback_is_reported_and_the_end_returns() {
  let mut system = owned_ref_stop_system_with_catcher();
  let errors = ErrorRecorder::installed_on(&system);
  let mut outside = new_system("Issue578Outside");
  let streamed = Log::default();
  let listener = outside.function_ref("error-listener", {
    let streamed = streamed.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>().filter(|error| error.log_source() == DISPATCHER_LOG_SOURCE) {
        streamed.push(error.message().unwrap_or_default());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let ran = Log::default();
  system
    .register_on_termination({
      let ran = ran.clone();
      move || ran.push("registered first")
    })
    .expect("registration before the end");
  system
    .register_on_termination({
      let ran = ran.clone();
      move || {
        ran.push("registered second");
        panic!("system termination callback");
      }
    })
    .expect("registration before the end");

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| system.terminate_and_run()));

  assert!(outcome.is_ok(), "the callback's panic must not reach the caller that drove the end");
  assert_eq!(ran.entries(), ["registered second", "registered first"]);
  assert_eq!(
    errors.take(),
    [dispatcher_report::<&str>(Some("system termination callback"))],
    "the failure is reported once, with its message"
  );
  assert!(system.is_terminated());
  outside.run_until_idle();
  assert_eq!(streamed.entries(), ["system termination callback"], "the event stream gets the report once");
}

// #637, control: without a catcher the kernel cannot catch the panic, so it
// unwinds out of the stop at once, as every other panic of such a system
// does (the `no_std` row of docs/pekko-differences.md).
#[test]
fn issue637_without_a_catcher_a_panicking_callback_unwinds_out_of_the_stop() {
  let mut system = ActorSystem::without_failure_catcher("OwnedRefStopUncaught", Arc::new(ChannelBoundary::new()));
  let reference = system.function_ref("uncaught", |_, _| {});
  let after = Arc::new(AtomicUsize::new(0));
  system.downgrade().on_termination({
    let reference = reference.clone();
    move |stopped| {
      assert!(stopped != &reference, "uncaught callback");
    }
  });
  system.downgrade().on_termination({
    let (reference, after) = (reference.clone(), after.clone());
    move |stopped| {
      if stopped == &reference {
        after.fetch_add(1, Ordering::SeqCst);
      }
    }
  });

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| system.stop(&reference)));
  let returned = outcome.expect_err("the panic must unwind out of the stop");
  assert_eq!(returned.downcast_ref::<&str>(), Some(&"uncaught callback"));
  assert_eq!(after.load(Ordering::SeqCst), 0, "the stop is cut short where the callback panicked");
}

// Section 5, row 5, through the end of the system.
#[test]
fn post_stop_reaches_its_own_function_ref_on_terminate() {
  let log = Log::default();
  let mut system = new_system("HookRefTerminate");
  let (_, reference) = start_teller(&mut system, false, &log);

  system.terminate_and_run();

  assert_ref_closed_after_post_stop(&system, &reference, &log);
}

// Section 5, row 5: a reference created inside the hook ends with its parent
// too. function_ref_spec.rs covers the individual stop
// (function_ref_created_in_post_stop_ends_with_its_parent).
#[test]
fn function_ref_created_in_post_stop_ends_with_its_parent_on_terminate() {
  let log = Log::default();
  let mut system = new_system("HookCreatedRef");
  let (_, reference) = start_teller(&mut system, true, &log);

  system.terminate_and_run();

  assert_ref_closed_after_post_stop(&system, &reference, &log);
}

/// Hands a `PoisonPill` to the user guardian and stops there, with `child` still
/// to handle its stop.
fn poison_user_guardian(system: &mut ActorSystem, child: &ActorRef) {
  let user = system.dead_letters().path().parent().with_child("user");
  system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
  assert!(system.run_one(), "the guardian takes the PoisonPill");
  assert!(!system.is_actor_terminated(child), "the last child still runs");
}

// Section 5, row 6 (needs #431/#441): watches made while the user guardian
// waits for its last child are answered after that child, also when
// `terminate` then drives the rest. The observer is a live `/system` function
// ref. A terminating actor still takes a watcher (DeathWatch.scala:183-191).
#[test]
fn guardian_watch_before_terminate_is_answered_after_the_last_child() {
  let log = Log::default();
  let mut system = new_system("WatchThenTerminate");
  let child = start(&mut system, "child", &[], &log);
  let (user, _) = guardians(&system).swap_remove(0);
  let observer = recorder(&mut system, &log, vec![(child.clone(), "child"), (user.clone(), "user")]);
  system.run_until_idle();
  poison_user_guardian(&mut system, &child);
  system.watch(&observer, &user);
  system.watch(&observer, &child);
  assert!(log.entries().is_empty(), "neither notice is early: {:?}", log.entries());

  system.terminate_and_run();

  assert_eq!(log.entries(), ["post_stop:child", "terminated:child", "terminated:user"]);
}

#[test]
fn terminate_runs_direct_root_child_post_stop_once_before_root_notice() {
  let log = Log::default();
  let mut system = new_system("RootChild");
  let root = system.resolve_actor_ref(&system.dead_letters().path().parent());
  start_below(&system, &root, "custom", &log);
  system.run_until_idle();
  let mut outside = new_system("Outside");
  let watcher = recorder(&mut outside, &log, vec![(root.clone(), "root")]);
  system.watch(&watcher, &root);

  system.terminate_and_run();

  assert_eq!(log.entries(), ["post_stop:custom", "terminated:root"]);
}

// Section 5, row 6, at the point of sending (needs #431/#441): each guardian
// notice follows the hook of the last child of its branch, and comes once.
#[test]
fn terminate_after_poison_pill_notifies_each_guardian_after_its_branch_hooks() {
  let log = Log::default();
  let mut system = new_system("PoisonThenTerminate");
  let child = start(&mut system, "child", &[], &log);
  let guardian = system_guardian(&system);
  start_below(&system, &guardian, "system_child", &log);
  system.run_until_idle();
  poison_user_guardian(&mut system, &child);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  assert!(log.entries().is_empty(), "no guardian notice is early: {:?}", log.entries());

  system.terminate_and_run();
  system.terminate_and_run();

  assert_eq!(
    log.entries(),
    ["post_stop:child", "terminated:user", "post_stop:system_child", "terminated:system", "terminated:root"]
  );
}

// Section 3: a `PoisonPill` and `terminate` reach the same points, so the
// system ends in order without any `terminate` call. The system guardian stops
// once the user guardian has ended (ActorRefProvider.scala:346-377), and its
// children stop the ordinary way before it does
// (dungeon/FaultHandling.scala:180-211, :247-266).
#[test]
fn poison_pill_alone_runs_the_post_stop_of_the_system_branch() {
  let log = Log::default();
  let mut system = new_system("PoisonAlone");
  let child = start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  start_below(&system, &guardian, "system_child", &log);
  system.run_until_idle();
  poison_user_guardian(&mut system, &child);

  system.run_until_idle();

  assert_eq!(log.entries(), ["post_stop:worker", "post_stop:system_child"]);
  assert!(system.is_terminated());
}

/// Watches `target` from `pre_start`, registers a termination hook with
/// `/system`, and records `Terminated(target)` before releasing the hook.
struct Observer {
  target: ActorRef,
  system_guardian: ActorRef,
  observed_user: bool,
  hook_requested: bool,
  log: Log,
}

impl Observer {
  fn maybe_done(&self, context: &mut ActorContext<'_>) {
    if self.observed_user && self.hook_requested {
      context.tell(&self.system_guardian, TerminationHookDone);
    }
  }
}

impl Actor for Observer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().is_some_and(|terminated| *terminated.target() == self.target) {
      self.log.push("observed:user");
      self.observed_user = true;
      self.maybe_done(context);
    } else if message.is::<TerminationHook>() {
      self.hook_requested = true;
      self.maybe_done(context);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    context.tell(&self.system_guardian, RegisterTerminationHook);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("post_stop:observer");
    Ok(())
  }
}

// Section 3 (needs #431/#441): an actor below `/system` that registers a
// termination hook and watches the user guardian handles that notice before
// `/system` stops it (ActorRefProvider.scala:342-356, :620-627).
#[test]
fn system_actor_handles_the_user_guardian_notice_before_it_stops() {
  let log = Log::default();
  let mut system = new_system("SystemObserver");
  start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  let (user, _) = guardians(&system).swap_remove(0);
  let observer = Props::new({
    let log = log.clone();
    let guardian = guardian.clone();
    move || Observer {
      target: user.clone(),
      system_guardian: guardian.clone(),
      observed_user: false,
      hook_requested: false,
      log: log.clone(),
    }
  });
  system
    .downgrade()
    .try_spawn_child(&guardian, observer, Some("observer"), SupervisorStrategy::default_strategy())
    .expect("the running system guardian takes a child");
  system.run_until_idle();
  assert!(log.entries().is_empty(), "a running guardian sends no notice yet: {:?}", log.entries());

  system.terminate_and_run();

  assert_eq!(log.entries(), ["post_stop:worker", "observed:user", "post_stop:observer"]);
}

// Section 3 (needs #431/#441): after an unwind that no catcher caught, the
// system is still brought to its end. The unwind starts in a watcher of the
// root guardian, in a system with no user actor, so no mailbox run and no actor
// frame is on the stack. The steps of Pekko's `finalTerminate` can be asked
// again (ActorSystem.scala:1143-1147).
#[test]
fn terminate_again_ends_the_system_after_a_guardian_notice_unwound() {
  let log = Log::default();
  let armed = Arc::new(AtomicBool::new(false));
  let mut system = new_system_without_catcher("UnwoundNotice");
  let (root, _) = guardians(&system).swap_remove(2);
  let mut outside = new_system("Outside");
  let watcher = outside.function_ref("panics", {
    let armed = armed.clone();
    let log = log.clone();
    move |_: Option<&ActorRef>, _: Message| {
      // Panics once, so no later notice panics while the test unwinds.
      assert!(!armed.swap(false, Ordering::SeqCst), "the guardian watcher fails");
      log.push("notice");
    }
  });
  system.watch(&watcher, &root);
  assert!(log.entries().is_empty(), "a running guardian sends no notice yet: {:?}", log.entries());
  armed.store(true, Ordering::SeqCst);
  let first = panic::catch_unwind(AssertUnwindSafe(|| system.terminate_and_run()));
  assert!(first.is_err(), "the panic of the watcher reaches the caller");

  system.terminate_and_run();

  assert!(system.is_terminated(), "the second call ends the system");
}

/// Reserves "done" for the sender of "stop" and stops, with one child to wait
/// for.
struct StopsThenReplies {
  log: Log,
}

impl Actor for StopsThenReplies {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "stop" {
      let reply_to = context.sender();
      context.stop_and_reply_after_termination(reply_to, "done");
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(node("child", &[], &self.log), "child").expect("the child name is free");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("post_stop:parent");
    Ok(())
  }
}

fn start_replier(system: &mut ActorSystem, log: &Log) -> (ActorRef, ActorRef) {
  let log = log.clone();
  let parent = system.actor_of(Props::new(move || StopsThenReplies { log: log.clone() }));
  system.run_until_idle();
  let child = child_of(system, &parent, "child");
  (parent, child)
}

/// Delivers the one waiting "stop" and leaves the parent waiting for its child.
fn step_until_parent_waits(system: &mut ActorSystem, parent: &ActorRef, child: &ActorRef, log: &Log) {
  assert!(system.run_one(), "the parent takes the stop message");
  assert!(!system.is_actor_terminated(parent), "the parent waits");
  assert!(!system.is_actor_terminated(child), "the child has not handled its stop");
  assert!(log.entries().is_empty(), "no hook and no reply yet: {:?}", log.entries());
}

const HOOKS_THEN_REPLY: [&str; 3] = ["post_stop:child", "post_stop:parent", "reply:done"];

// Section 5, row 7, with an `ask`: the reply reserved for the end of the parent
// survives the end of the system. Pekko completes the ask's temporary ref with
// the first message it takes (pattern/AskSupport.scala:614-629); replying after
// the stop is the port's `stop_and_reply_after_termination`.
#[test]
fn ask_reply_deferred_until_stop_survives_terminate() {
  let log = Log::default();
  let mut system = new_system("DeferredAskTerminate");
  let mut outside = new_system("Outside");
  let piped = recorder(&mut outside, &log, Vec::new());
  let (parent, child) = start_replier(&mut system, &log);
  let ask = parent.ask("stop");
  ask.pipe_to(piped);
  step_until_parent_waits(&mut system, &parent, &child, &log);
  assert!(!ask.is_completed());

  system.terminate_and_run();

  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .map(|reply| reply.downcast_ref::<&str>().copied());
  assert!(matches!(reply, Ok(Some("done"))), "the ask gets its reply: {reply:?}");
  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
}

// Section 5, row 7, the same input driven by the individual stop alone.
#[test]
fn ask_reply_deferred_until_stop_follows_an_individual_stop() {
  let log = Log::default();
  let mut system = new_system("DeferredAskStop");
  let mut outside = new_system("Outside");
  let piped = recorder(&mut outside, &log, Vec::new());
  let (parent, child) = start_replier(&mut system, &log);
  let ask = parent.ask("stop");
  ask.pipe_to(piped);
  step_until_parent_waits(&mut system, &parent, &child, &log);
  assert!(!ask.is_completed());

  system.run_until_idle();

  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .map(|reply| reply.downcast_ref::<&str>().copied());
  assert!(matches!(reply, Ok(Some("done"))), "the ask gets its reply: {reply:?}");
  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
  system.terminate_and_run();
  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
}

// Section 5, row 7, counting the sends: an ask keeps only its first reply, so a
// sender that records every message shows that "done" goes out once.
#[test]
fn deferred_reply_is_sent_once_on_terminate() {
  let log = Log::default();
  let mut system = new_system("DeferredOnceTerminate");
  let mut outside = new_system("Outside");
  let sender = recorder(&mut outside, &log, Vec::new());
  let (parent, child) = start_replier(&mut system, &log);
  parent.tell("stop", sender);
  step_until_parent_waits(&mut system, &parent, &child, &log);

  system.terminate_and_run();

  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
  system.run_until_idle();
  system.terminate_and_run();
  drop(system);
  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
}

// #1927 / Actor.scala L518 + PipeToSupport.scala L31:
// `stop_and_reply_after_termination` mirrors `context.stop(self)` followed by
// `future pipeTo replyTo` inside the actor, so the recipient observes the
// stopped actor (`self`) as `sender()`, not itself.
#[test]
fn stop_and_reply_after_termination_names_stopped_actor_as_sender() {
  struct CaptureSender {
    captured: Arc<Mutex<Option<(String, ActorRef)>>>,
  }

  impl Actor for CaptureSender {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&str>() {
        *self.captured.lock().unwrap() = Some(((*text).to_string(), context.sender()));
      };
      Ok(())
    }
  }

  let log = Log::default();
  let mut system = new_system("DeferredReplySender");
  let captured = Arc::new(Mutex::new(None));
  let receiver = system.actor_of(Props::new({
    let captured = Arc::clone(&captured);
    move || CaptureSender { captured: Arc::clone(&captured) }
  }));
  let (parent, _child) = start_replier(&mut system, &log);
  parent.tell("stop", receiver.clone());
  system.run_until_idle();

  let (reply, observed_sender) = captured.lock().unwrap().clone().expect("receiver received deferred reply");
  assert_eq!(reply, "done");
  assert_ne!(observed_sender, receiver, "deferred reply must not name the recipient itself as sender");
  assert_eq!(observed_sender, parent, "deferred reply must name the stopped actor as sender");
  system.terminate();
}

// Section 5, row 7, counting the sends through the individual stop.
#[test]
fn deferred_reply_is_sent_once_on_individual_stop() {
  let log = Log::default();
  let mut system = new_system("DeferredOnceStop");
  let mut outside = new_system("Outside");
  let sender = recorder(&mut outside, &log, Vec::new());
  let (parent, child) = start_replier(&mut system, &log);
  parent.tell("stop", sender);
  step_until_parent_waits(&mut system, &parent, &child, &log);

  system.run_until_idle();

  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
  system.terminate_and_run();
  drop(system);
  assert_eq!(log.entries(), HOOKS_THEN_REPLY);
}
// Issue #437 regression tests: ActorSystem::stop / WeakActorSystem::stop
// routes top-level children (`/user/*`, `/system/*`) via guardian `StopChild`,
// while non-top-level actors and `/system/<name>` function refs bypass it.
// ============================================================================

struct ReceiveAndStop {
  name: &'static str,
  log: Log,
}

impl Actor for ReceiveAndStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.push(format!("receive:{}:{text}", self.name));
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("post_stop:{}", self.name));
    Ok(())
  }
}

fn receive_and_stop(name: &'static str, log: &Log) -> Props {
  let log = log.clone();
  Props::new(move || ReceiveAndStop { name, log: log.clone() })
}

type DeadLetters = Arc<Mutex<Vec<(ActorRef, ActorRef, Option<&'static str>)>>>;

fn subscribe_dead_letters(system: &mut ActorSystem, outside: &mut ActorSystem) -> DeadLetters {
  let recorded: DeadLetters = Arc::new(Mutex::new(Vec::new()));
  let sink = {
    let recorded = recorded.clone();
    outside.function_ref("dead-letter-recorder", move |_: Option<&ActorRef>, message: Message| {
      if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
        let text = dead_letter.message().downcast_ref::<&'static str>().copied();
        recorded.lock().expect("dead letters").push((
          dead_letter.sender().clone(),
          dead_letter.recipient().clone(),
          text,
        ));
      }
    })
  };
  system.event_stream().subscribe(Some(sink), EventClass::of::<DeadLetter>());
  recorded
}

fn guardian_dead_letter_count(letters: &DeadLetters, sender: &ActorRef, guardian: &ActorRef) -> usize {
  letters.lock().expect("dead letters").iter().filter(|(from, to, _)| from == sender && to == guardian).count()
}

fn subscribe_guardian_unhandled(
  system: &ActorSystem,
  outside: &mut ActorSystem,
  guardian: &ActorRef,
) -> Arc<AtomicUsize> {
  let unhandled = Arc::new(AtomicUsize::new(0));
  let listener = outside.function_ref("unhandled", {
    let unhandled = unhandled.clone();
    let sender = system.dead_letters();
    let guardian = guardian.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<UnhandledMessage>() {
        if event.sender() == &sender && event.recipient() == &guardian {
          unhandled.fetch_add(1, Ordering::SeqCst);
        }
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
  unhandled
}

// R1: `ActorSystem::stop` on a `/user/*` top-level actor sends `StopChild` to
// `/user` instead of enqueuing `Terminate` directly on the actor, so a normal
// message queued on the actor before `stop` is processed on the first `run_one`.
#[test]
fn system_stop_top_level_user_actor_routes_via_stop_child_after_queued_message() {
  let log = Log::default();
  let mut system = new_system("StopChildR1");
  let mut outside = new_system("StopChildR1Outside");
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let actor = system.actor_of(receive_and_stop("a", &log));
  system.run_until_idle();
  assert!(log.entries().is_empty());

  actor.tell("hello", system.dead_letters());
  system.stop(&actor);

  assert!(system.run_one(), "first step delivers the queued normal message to the actor");
  assert_eq!(log.entries(), ["receive:a:hello"]);
  assert!(!system.is_actor_terminated(&actor), "Terminate has not run yet");

  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "StopChild stops the top-level actor");
  assert_eq!(log.entries(), ["receive:a:hello", "post_stop:a"]);
  let recorded = dead_letters.lock().expect("dead letters");
  assert!(
    !recorded.iter().any(|(_, recipient, text)| recipient == &actor && *text == Some("hello")),
    "hello must not become a dead letter: {recorded:?}"
  );
}

// R1b: `WeakActorSystem::stop` routes both `/user/*` and `/system/*` regular
// top-level actors through their guardians via `StopChild`.
#[test]
fn weak_system_stop_top_level_user_and_system_actors_route_via_stop_child() {
  let log = Log::default();
  let mut system = new_system("StopChildWeak");
  let system_guardian = guardians(&system).swap_remove(1).0;
  let user_actor = system.actor_of(receive_and_stop("user_a", &log));
  let sys_actor = system
    .downgrade()
    .try_spawn_child(
      &system_guardian,
      receive_and_stop("sys_a", &log),
      Some("sys_a"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("spawn child under /system");
  system.run_until_idle();
  assert!(log.entries().is_empty());

  let weak = system.downgrade();
  user_actor.tell("hello-user", system.dead_letters());
  weak.stop(&user_actor);

  assert!(system.run_one(), "first step delivers hello-user before StopChild stops user_a");
  assert_eq!(log.entries(), ["receive:user_a:hello-user"]);
  assert!(!system.is_actor_terminated(&user_actor));

  system.run_until_idle();
  assert!(system.is_actor_terminated(&user_actor));
  assert_eq!(log.entries(), ["receive:user_a:hello-user", "post_stop:user_a"]);

  sys_actor.tell("hello-sys", system.dead_letters());
  weak.stop(&sys_actor);

  assert!(system.run_one(), "first step delivers hello-sys before StopChild stops sys_a");
  assert_eq!(log.entries(), ["receive:user_a:hello-user", "post_stop:user_a", "receive:sys_a:hello-sys"]);
  assert!(!system.is_actor_terminated(&sys_actor));

  system.run_until_idle();
  assert!(system.is_actor_terminated(&sys_actor));
  assert_eq!(
    log.entries(),
    ["receive:user_a:hello-user", "post_stop:user_a", "receive:sys_a:hello-sys", "post_stop:sys_a"]
  );
}

// R2: `ActorSystem::stop` on `/user/*` follows `/user` guardian's FIFO order
// behind an earlier normal message sent to `/user`.
#[test]
fn system_stop_top_level_user_actor_preserves_guardian_fifo_order() {
  let log = Log::default();
  let mut system = new_system("StopChildR2");
  let mut outside = new_system("StopChildR2Outside");
  let unhandled_sink = {
    let log = log.clone();
    outside.function_ref("unhandled-recorder", move |_: Option<&ActorRef>, message: Message| {
      if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
        if let Some(text) = unhandled.message().downcast_ref::<&'static str>() {
          log.push(format!("unhandled:{text}"));
        }
      }
    })
  };
  system.event_stream().subscribe(Some(unhandled_sink), EventClass::of::<UnhandledMessage>());
  let actor = system.actor_of(receive_and_stop("a", &log));
  system.run_until_idle();
  assert!(log.entries().is_empty());

  let user_guardian = system.resolve_actor_ref(&actor.path().parent());
  user_guardian.tell("ping", system.dead_letters());
  system.stop(&actor);

  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor));
  assert_eq!(log.entries(), ["unhandled:ping", "post_stop:a"]);
}

// R3: Once `/user` guardian is down (`PoisonPill` handled), `ActorSystem::stop`
// on a `/user/*` actor emits one `DeadLetter` addressed to `/user` from
// `dead_letters` (the undelivered `StopChild`).
#[test]
fn system_stop_top_level_user_actor_after_guardian_down_dead_letters_stop_child() {
  let log = Log::default();
  let mut system = new_system("StopChildR3");
  let mut outside = new_system("StopChildR3Outside");
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let actor = system.actor_of(receive_and_stop("a", &log));
  let user_guardian = system.resolve_actor_ref(&actor.path().parent());
  system.run_until_idle();
  assert!(log.entries().is_empty());

  poison_user_guardian(&mut system, &actor);
  system.stop(&actor);
  system.run_until_idle();

  let dead_letter_sender = system.dead_letters();
  let guardian_dead_letters: Vec<_> = dead_letters
    .lock()
    .expect("dead letters")
    .iter()
    .filter(|(sender, recipient, _)| recipient == &user_guardian && sender == &dead_letter_sender)
    .cloned()
    .collect();
  assert_eq!(
    guardian_dead_letters.len(),
    1,
    "expected 1 DeadLetter(StopChild) to user_guardian from dead_letters, got: {guardian_dead_letters:?}"
  );
}

#[test]
fn system_and_weak_stop_dead_letter_stop_child_when_system_guardian_is_down() {
  let log = Log::default();
  let mut system = new_system("StopChildSystemDown");
  let mut outside = new_system("StopChildSystemDownOutside");
  let guardian = system_guardian(&system);
  let sender = system.dead_letters();
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let unhandled = subscribe_guardian_unhandled(&system, &mut outside, &guardian);
  let actor = start_below(&system, &guardian, "child", &log);
  let weak = system.downgrade();
  let counts = || (guardian_dead_letter_count(&dead_letters, &sender, &guardian), unhandled.load(Ordering::SeqCst));
  system.run_until_idle();

  system.stop(&actor);
  system.stop(&guardian);
  assert!(!system.is_terminated());
  assert_eq!(counts(), (0, 0), "the first StopChild is still queued");

  system.run_until_idle();
  assert!(system.is_terminated());
  assert_eq!(counts(), (1, 0), "delivery to the down guardian publishes one DeadLetter");

  system.stop(&actor);
  assert_eq!(counts(), (2, 0), "ActorSystem::stop publishes one DeadLetter before polling");
  weak.stop(&actor);
  assert_eq!(counts(), (3, 0), "WeakActorSystem::stop publishes one DeadLetter before polling");
  system.run_until_idle();
  assert_eq!(counts(), (3, 0));
}

// R4 (GREEN guard): Non-top-level child `/user/parent/child` bypasses
// `StopChild` and receives `Terminate` directly (`ActorSystem.scala:977`).
#[test]
fn system_stop_non_top_level_child_sends_direct_terminate_without_stop_child() {
  let log = Log::default();
  let mut system = new_system("StopChildR4");
  let mut outside = new_system("StopChildR4Outside");
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let parent = system.actor_of(receive_and_stop("parent", &log));
  let child = system
    .downgrade()
    .try_spawn_child(&parent, receive_and_stop("child", &log), Some("child"), SupervisorStrategy::default_strategy())
    .expect("spawn child");
  system.run_until_idle();
  assert!(log.entries().is_empty());

  child.tell("hello", system.dead_letters());
  system.stop(&child);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&child));
  assert_eq!(log.entries(), ["post_stop:child"], "direct Terminate preempts normal message hello");
  let recorded = dead_letters.lock().expect("dead letters");
  assert!(
    recorded.iter().any(|(_, recipient, text)| recipient == &child && *text == Some("hello")),
    "hello must become a dead letter for child: {recorded:?}"
  );
}

// H1 (GREEN guard): `/system/<name>` function references are closed
// synchronously by `ActorSystem::stop` and `WeakActorSystem::stop`, without
// routing through `/system` guardian's `StopChild` queue.
#[test]
fn system_stop_and_weak_stop_close_system_function_ref_synchronously() {
  let log = Log::default();
  let mut system = new_system("StopChildH1");
  let mut outside = new_system("StopChildH1Outside");
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let system_guardian = guardians(&system).swap_remove(1).0;
  let ref_direct = {
    let log = log.clone();
    system.function_ref("sync-direct", move |_: Option<&ActorRef>, _: Message| log.push("handler:direct"))
  };
  let ref_weak = {
    let log = log.clone();
    system.function_ref("sync-weak", move |_: Option<&ActorRef>, _: Message| log.push("handler:weak"))
  };
  assert_eq!(ref_direct.path().parent(), system_guardian.path());
  assert_eq!(ref_weak.path().parent(), system_guardian.path());
  system.run_until_idle();

  system.stop(&ref_direct);
  ref_direct.tell("late-direct", system.dead_letters());
  assert!(log.entries().is_empty(), "ActorSystem::stop must close function ref before run_one");

  system.downgrade().stop(&ref_weak);
  ref_weak.tell("late-weak", system.dead_letters());
  assert!(log.entries().is_empty(), "WeakActorSystem::stop must close function ref before run_one");

  system.run_until_idle();
  assert!(log.entries().is_empty());
  let recorded = dead_letters.lock().expect("dead letters");
  assert!(
    !recorded.iter().any(|(_, recipient, _)| recipient == &system_guardian),
    "stopping function refs must not dead-letter to system_guardian: {recorded:?}"
  );
}

#[derive(Clone)]
enum HookMode {
  WaitForRelease,
  StopSelf,
  AsyncFlush(ActorRef),
}

struct HookActor {
  name: &'static str,
  system_guardian: ActorRef,
  register_times: usize,
  mode: HookMode,
  log: Log,
  hook_count: Arc<AtomicUsize>,
  sender_was_system_guardian: Arc<AtomicBool>,
}

impl Actor for HookActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for _ in 0..self.register_times {
      context.tell(&self.system_guardian, RegisterTerminationHook);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.hook_count.fetch_add(1, Ordering::SeqCst);
      if context.sender() == self.system_guardian {
        self.sender_was_system_guardian.store(true, Ordering::SeqCst);
      }
      match &self.mode {
        | HookMode::WaitForRelease => {
          self.log.push(format!("hook:received:{}", self.name));
        },
        | HookMode::StopSelf => {
          self.log.push(format!("hook:stopping:{}", self.name));
          let self_ref = context.self_ref();
          context.stop(&self_ref);
        },
        | HookMode::AsyncFlush(store) => {
          self.log.push("hook:start");
          context.tell(store, "flush");
        },
      }
      return Ok(());
    }
    if message == "flushed" || message == "flush_done" || message == "release" {
      self.log.push("hook:done");
      context.tell(&self.system_guardian, TerminationHookDone);
      return Ok(());
    }
    if message == "register_now" {
      context.tell(&self.system_guardian, RegisterTerminationHook);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("post_stop:{}", self.name));
    Ok(())
  }
}

struct StoreActor {
  log: Log,
}

impl Actor for StoreActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "flush" {
      self.log.push("store:flushed");
      let sender = context.sender();
      context.tell(&sender, "flushed");
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("post_stop:store");
    Ok(())
  }
}

struct RecordingLogger {
  log: Log,
}

impl Actor for RecordingLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      let sender = context.sender();
      context.tell(&sender, LoggerInitialized);
      return Ok(());
    }
    if let Some(info) = message.downcast_ref::<Info>() {
      self.log.push(format!("log:{}", info.message().expect("the event carries a message")));
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("post_stop:logger");
    Ok(())
  }
}

fn system_guardian(system: &ActorSystem) -> ActorRef {
  let root = system.dead_letters().path().parent();
  system.resolve_actor_ref(&root.with_child("system"))
}

fn spawn_below_with_props(system: &ActorSystem, parent: &ActorRef, name: &'static str, props: Props) -> ActorRef {
  system
    .downgrade()
    .try_spawn_child(parent, props, Some(name), SupervisorStrategy::default_strategy())
    .expect("a live parent takes a child")
}

struct HookHandle {
  actor: ActorRef,
  hook_count: Arc<AtomicUsize>,
  sender_was_system_guardian: Arc<AtomicBool>,
}

fn spawn_hook(
  system: &ActorSystem,
  parent: &ActorRef,
  name: &'static str,
  register_times: usize,
  mode: HookMode,
  log: &Log,
) -> HookHandle {
  let sg = system_guardian(system);
  let hook_count = Arc::new(AtomicUsize::new(0));
  let sender_was_system_guardian = Arc::new(AtomicBool::new(false));
  let props = Props::new({
    let log = log.clone();
    let hook_count = hook_count.clone();
    let sender_was_system_guardian = sender_was_system_guardian.clone();
    move || HookActor {
      name,
      system_guardian: sg.clone(),
      register_times,
      mode: mode.clone(),
      log: log.clone(),
      hook_count: hook_count.clone(),
      sender_was_system_guardian: sender_was_system_guardian.clone(),
    }
  });
  let actor = spawn_below_with_props(system, parent, name, props);
  HookHandle { actor, hook_count, sender_was_system_guardian }
}

#[test]
fn system_guardian_waits_for_termination_hook_done_before_stopping_system_branch() {
  let log = Log::default();
  let mut system = new_system("HookWaitsForDone");
  let worker = start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  system.run_until_idle();

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();

  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
  assert!(hook.sender_was_system_guardian.load(Ordering::SeqCst));
  assert!(!system.is_actor_terminated(&hook.actor));
  assert!(!system.is_terminated());
  assert_eq!(log.entries(), ["post_stop:worker", "terminated:user", "hook:received:hook"]);

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(
    log.entries(),
    [
      "post_stop:worker",
      "terminated:user",
      "hook:received:hook",
      "hook:done",
      "post_stop:hook",
      "terminated:system",
      "terminated:root",
    ]
  );
}

#[test]
fn system_and_weak_stop_leave_system_children_alive_while_waiting_for_a_hook() {
  let log = Log::default();
  let mut system = new_system("StopChildDuringHook");
  let guardian = system_guardian(&system);
  let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
  let direct = start_below(&system, &guardian, "direct", &log);
  let weak = start_below(&system, &guardian, "weak", &log);
  let mut outside = new_system("StopChildDuringHookOutside");
  let dead_letters = subscribe_dead_letters(&mut system, &mut outside);
  let unhandled = subscribe_guardian_unhandled(&system, &mut outside, &guardian);
  system.run_until_idle();

  system.terminate_and_run();

  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
  assert!(hook.sender_was_system_guardian.load(Ordering::SeqCst));
  assert!(!system.is_terminated());
  assert_eq!(log.entries(), ["hook:received:hook"]);
  assert_eq!(unhandled.load(Ordering::SeqCst), 0);

  system.stop(&direct);
  system.run_until_idle();
  let after_direct =
    (guardian_dead_letter_count(&dead_letters, &system.dead_letters(), &guardian), unhandled.load(Ordering::SeqCst));

  system.downgrade().stop(&weak);
  system.run_until_idle();

  assert_eq!(
    (system.is_actor_terminated(&direct), system.is_actor_terminated(&weak)),
    (false, false),
    "both children stay alive until the hook answers"
  );
  assert!(!system.is_terminated());
  assert_eq!(log.entries(), ["hook:received:hook"]);
  assert_eq!(after_direct, (0, 1));
  assert_eq!(unhandled.load(Ordering::SeqCst), 2);
  assert_eq!(guardian_dead_letter_count(&dead_letters, &system.dead_letters(), &guardian), 0);

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(system.is_actor_terminated(&direct));
  assert!(system.is_actor_terminated(&weak));
  let entries = log.entries();
  assert_eq!(entries[1], "hook:done");
  for stopped in ["post_stop:direct", "post_stop:weak"] {
    assert_eq!(entries.iter().filter(|entry| entry.as_str() == stopped).count(), 1);
  }
}

/// A function reference below `/system` that is stopped through the system
/// guardian while it waits for a hook stops at once, as `stop` stops it in
/// every phase, so a hook that waits for its `Terminated` can answer (#1191).
#[test]
fn stop_through_guardian_stops_a_function_reference_while_waiting_for_a_hook() {
  let log = Log::default();
  let mut system = new_system("StopThroughGuardianDuringHook");
  let guardian = system_guardian(&system);
  let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
  let probe = system.function_ref("probe", |_: Option<&ActorRef>, _: Message| {});
  let actor = start_below(&system, &guardian, "actor", &log);
  system.run_until_idle();

  system.terminate_and_run();
  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
  assert!(!system.is_terminated());

  assert!(system.downgrade().stop_through_guardian(&probe));
  assert!(system.downgrade().stop_through_guardian(&actor));
  system.run_until_idle();

  assert_eq!(
    (system.is_actor_terminated(&probe), system.is_actor_terminated(&actor)),
    (true, false),
    "the function reference stops while the actor waits for the hook"
  );
  assert!(!system.is_terminated());

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(system.is_actor_terminated(&actor));
}

#[test]
fn system_guardian_async_flush_hook_completes_during_terminate() {
  let log = Log::default();
  let mut system = new_system("HookAsyncFlush");
  start(&mut system, "user_worker", &[], &log);
  let guardian = system_guardian(&system);
  let store = spawn_below_with_props(
    &system,
    &guardian,
    "store",
    Props::new({
      let log = log.clone();
      move || StoreActor { log: log.clone() }
    }),
  );
  let _hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::AsyncFlush(store), &log);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  system.run_until_idle();

  system.terminate_and_run();

  assert!(system.is_terminated());
  let entries = log.entries();
  assert_eq!(&entries[..5], ["post_stop:user_worker", "terminated:user", "hook:start", "store:flushed", "hook:done"]);
  assert_eq!(&entries[7..], ["terminated:system", "terminated:root"]);
  assert!(
    entries[5..7] == ["post_stop:hook", "post_stop:store"] || entries[5..7] == ["post_stop:store", "post_stop:hook"],
    "both system actors stop after hook:done and before terminated:system: {entries:?}"
  );
}

#[test]
fn system_guardian_proceeds_when_registered_hook_terminates_without_done() {
  let log = Log::default();
  let mut system = new_system("HookStopsSelf");
  let worker = start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  let hook1 = spawn_hook(&system, &guardian, "hook1", 1, HookMode::WaitForRelease, &log);
  let hook2 = spawn_hook(&system, &guardian, "hook2", 1, HookMode::StopSelf, &log);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  system.run_until_idle();

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&hook2.actor));
  assert!(!system.is_actor_terminated(&hook1.actor));
  assert!(!system.is_terminated());
  let mid = log.entries();
  assert!(mid.iter().any(|entry| entry == "post_stop:hook2"), "hook2 stopped itself: {mid:?}");
  assert!(!mid.iter().any(|entry| entry == "terminated:system"), "system guardian still waits for hook1: {mid:?}");

  hook1.actor.tell("release", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  let final_entries = log.entries();
  let hook1_stop = final_entries.iter().position(|entry| entry == "post_stop:hook1").expect("hook1 stopped");
  let system_term = final_entries.iter().position(|entry| entry == "terminated:system").expect("system terminated");
  let root_term = final_entries.iter().position(|entry| entry == "terminated:root").expect("root terminated");
  assert!(hook1_stop < system_term && system_term < root_term, "unexpected order: {final_entries:?}");
}

#[test]
fn hook_terminated_before_user_shutdown_is_removed_and_not_awaited() {
  let log = Log::default();
  let mut system = new_system("HookDiedEarly");
  let guardian = system_guardian(&system);
  let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
  let dead_hook_notifications = Arc::new(AtomicUsize::new(0));
  let mut outside = new_system("Outside");
  let dead_letter_listener = outside.function_ref("dead_letters", {
    let hook_ref = hook.actor.clone();
    let dead_hook_notifications = dead_hook_notifications.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
        if *dead_letter.recipient() == hook_ref && dead_letter.message().is::<TerminationHook>() {
          dead_hook_notifications.fetch_add(1, Ordering::SeqCst);
        }
      }
    }
  });
  system.event_stream().subscribe(Some(dead_letter_listener), EventClass::of::<DeadLetter>());
  system.run_until_idle();

  system.stop(&hook.actor);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&hook.actor));

  system.terminate_and_run();

  assert!(system.is_terminated());
  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 0);
  assert_eq!(dead_hook_notifications.load(Ordering::SeqCst), 0);
}

#[test]
fn duplicate_hook_registration_notifies_once_and_needs_one_done() {
  let log = Log::default();
  let mut system = new_system("HookDuplicate");
  let worker = start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  let hook = spawn_hook(&system, &guardian, "hook", 2, HookMode::WaitForRelease, &log);
  system.run_until_idle();

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();

  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
  assert!(!system.is_terminated());

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
}

#[test]
fn register_from_dead_letters_and_late_register_during_terminating_are_unhandled() {
  let log = Log::default();
  let mut system = new_system("HookUnhandled");
  let sg = system_guardian(&system);
  let worker = start(&mut system, "worker", &[], &log);
  let hook = spawn_hook(&system, &sg, "hook", 1, HookMode::WaitForRelease, &log);
  let late_hook = spawn_hook(&system, &sg, "late_hook", 0, HookMode::WaitForRelease, &log);
  let unhandled = Arc::new(Mutex::new(Vec::<(ActorRef, ActorRef)>::new()));
  let mut outside = new_system("Outside");
  let unhandled_listener = outside.function_ref("unhandled", {
    let unhandled = unhandled.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<UnhandledMessage>() {
        if event.message().is::<RegisterTerminationHook>() {
          unhandled.lock().expect("unhandled log").push((event.sender().clone(), event.recipient().clone()));
        }
      }
    }
  });
  system.event_stream().subscribe(Some(unhandled_listener), EventClass::of::<UnhandledMessage>());
  system.run_until_idle();

  sg.tell(RegisterTerminationHook, system.dead_letters());
  system.run_until_idle();
  assert_eq!(unhandled.lock().expect("unhandled log").as_slice(), &[(system.dead_letters(), sg.clone())]);

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();
  assert!(!system.is_terminated());

  late_hook.actor.tell("register_now", system.dead_letters());
  system.run_until_idle();
  assert_eq!(late_hook.hook_count.load(Ordering::SeqCst), 0);
  assert_eq!(
    unhandled.lock().expect("unhandled log").as_slice(),
    &[(system.dead_letters(), sg.clone()), (late_hook.actor, sg)]
  );

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_terminated());
}

#[test]
fn default_loggers_are_stopped_after_all_termination_hooks_done() {
  let log = Log::default();
  let mut system = new_system("HookDefaultLoggers");
  let worker = start(&mut system, "worker", &[], &log);
  let guardian = system_guardian(&system);
  let logger = spawn_below_with_props(
    &system,
    &guardian,
    "logger",
    Props::new({
      let log = log.clone();
      move || RecordingLogger { log: log.clone() }
    }),
  );
  let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
  let _outside = watch_guardians_from_outside(&mut system, &log);
  system.event_stream().start_default_loggers(slice::from_ref(&logger), LogLevel::Info).expect("the loggers start");
  system.run_until_idle();

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&logger));
  assert!(!system.is_terminated());
  system.event_stream().publish(Info::new("test".to_string(), 0, "during-hook"));
  system.run_until_idle();
  assert!(log.entries().iter().any(|entry| entry == "log:during-hook"));

  hook.actor.tell("flush_done", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(system.is_actor_terminated(&logger));
  let entries = log.entries();
  let hook_done = entries.iter().position(|entry| entry == "hook:done").expect("hook finished");
  let logger_stop = entries.iter().position(|entry| entry == "post_stop:logger").expect("logger stopped");
  let system_term = entries.iter().position(|entry| entry == "terminated:system").expect("system terminated");
  let root_term = entries.iter().position(|entry| entry == "terminated:root").expect("root terminated");
  assert!(
    hook_done < logger_stop && logger_stop < system_term && system_term < root_term,
    "default logger must stop after hooks complete and before system guardian terminates: {entries:?}"
  );

  system.event_stream().publish(Info::new("test".to_string(), 0, "after-stop"));
  system.run_until_idle();
  assert!(!log.entries().iter().any(|entry| entry == "log:after-stop"));
}

#[test]
fn terminate_remains_terminating_while_hook_is_pending_and_completes_on_done_or_drop() {
  {
    let log = Log::default();
    let mut system = new_system("PendingHookDone");
    let guardian = system_guardian(&system);
    let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
    let _outside = watch_guardians_from_outside(&mut system, &log);
    system.run_until_idle();

    system.terminate_and_run();

    assert!(!system.is_terminated());
    assert!(!system.is_actor_terminated(&hook.actor));
    assert_eq!(hook.hook_count.load(Ordering::SeqCst), 1);
    assert!(!log.entries().iter().any(|entry| entry == "terminated:system"));

    hook.actor.tell("flush_done", system.dead_letters());
    system.run_until_idle();

    assert!(system.is_terminated());
    assert_eq!(
      log.entries(),
      ["terminated:user", "hook:received:hook", "hook:done", "post_stop:hook", "terminated:system", "terminated:root"]
    );
  }

  {
    let log = Log::default();
    let mut system = new_system("PendingHookTerminated");
    let guardian = system_guardian(&system);
    let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
    let _outside = watch_guardians_from_outside(&mut system, &log);
    system.run_until_idle();

    system.terminate_and_run();

    assert!(!system.is_terminated());
    assert!(!system.is_actor_terminated(&hook.actor));
    assert!(!log.entries().iter().any(|entry| entry == "terminated:system"));

    // The guardian that waits for its hooks takes no `StopChild`
    // (`ActorRefProvider.scala:363-366`), so the hook ends by itself.
    hook.actor.tell(PoisonPill, system.dead_letters());
    system.run_until_idle();

    assert!(system.is_terminated());
    assert_eq!(
      log.entries(),
      ["terminated:user", "hook:received:hook", "post_stop:hook", "terminated:system", "terminated:root"]
    );
  }

  {
    let log = Log::default();
    let mut system = new_system("PendingHookDrop");
    let guardian = system_guardian(&system);
    let hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
    system.run_until_idle();

    system.terminate_and_run();

    assert!(!system.is_terminated());
    assert!(!system.is_actor_terminated(&hook.actor));
    drop(system);
  }
}

#[derive(Debug)]
enum GuardianStop {
  Kill,
  PoisonPill,
  Stop,
}

impl GuardianStop {
  const ALL: [Self; 3] = [Self::Kill, Self::PoisonPill, Self::Stop];

  fn apply(&self, system: &mut ActorSystem) {
    let guardian = system_guardian(system);
    match self {
      | Self::Kill => guardian.tell(Kill, system.dead_letters()),
      | Self::PoisonPill => guardian.tell(PoisonPill, system.dead_letters()),
      | Self::Stop => system.stop(&guardian),
    }
  }
}

#[test]
fn down_system_guardian_does_not_hang_termination_hook_wait() {
  for action in GuardianStop::ALL {
    let log = Log::default();
    let mut system = new_system(&format!("SystemDownActive{action:?}"));
    let guardian = system_guardian(&system);
    let _hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
    system.run_until_idle();

    action.apply(&mut system);
    system.run_until_idle();

    assert!(system.is_terminated(), "{action:?} on active /system must terminate without hanging on hooks");
  }

  for action in GuardianStop::ALL {
    let log = Log::default();
    let mut system = new_system(&format!("SystemDownTerminating{action:?}"));
    let guardian = system_guardian(&system);
    let _hook = spawn_hook(&system, &guardian, "hook", 1, HookMode::WaitForRelease, &log);
    system.run_until_idle();

    system.terminate_and_run();
    assert!(!system.is_terminated(), "pending hook keeps system in terminating phase before {action:?}");

    action.apply(&mut system);
    system.run_until_idle();

    assert!(system.is_terminated(), "{action:?} on terminating /system must finish without hanging on hooks");
  }
}

#[test]
fn register_termination_hook_from_terminated_sender_is_ignored_without_hanging() {
  let log = Log::default();
  let mut system = new_system("TerminatedHookSender");
  let unhandled_count = Arc::new(AtomicUsize::new(0));
  let unhandled_counter = Arc::clone(&unhandled_count);
  let listener = system.function_ref("unhandled-probe", move |_: Option<&ActorRef>, message: Message| {
    if message.is::<UnhandledMessage>() {
      unhandled_counter.fetch_add(1, Ordering::SeqCst);
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());

  let stopped = start(&mut system, "stopped-hook", &[], &log);
  system.run_until_idle();
  system.stop(&stopped);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&stopped));

  let guardian = system_guardian(&system);
  guardian.tell(RegisterTerminationHook, stopped);
  system.run_until_idle();

  assert_eq!(unhandled_count.load(Ordering::SeqCst), 0, "RegisterTerminationHook from a stopped actor is handled");

  system.terminate_and_run();
  assert!(system.is_terminated(), "terminated sender must not be awaited during shutdown");
}

// ============================================================================
// Issue #480: ActorSystem::register_on_termination regression tests
// ============================================================================

/// Actor that registers a system termination callback from inside `post_stop_with_context`.
struct RegistersInPostStop {
  name: &'static str,
  log: Log,
  registration_ok: Arc<AtomicBool>,
}

impl Actor for RegistersInPostStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push(format!("post_stop:{}", self.name));
    let log = self.log.clone();
    let label = format!("cb:from_post_stop:{}", self.name);
    let ok = context
      .system()
      .register_on_termination(move || {
        log.push(label);
      })
      .is_ok();
    self.registration_ok.store(ok, Ordering::SeqCst);
    Ok(())
  }
}

/// Actor that panics on `"boom"` so a catcher-less system records a fatal unwind.
struct PanicsOnBoom;

impl Actor for PanicsOnBoom {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "fatal actor panic");
    Ok(())
  }
}

/// Actor that re-enters via `WeakActorSystem::receive_directly`, reusing the permit,
/// and registers a callback before killing `/user`.
struct ReentersWithPermit {
  partner: ActorRef,
  log: Log,
}

impl Actor for ReentersWithPermit {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"trigger") {
      let weak = context.system();
      let _outcome = weak.receive_directly(&self.partner, Message::new("ping"), context.self_ref());
      let log = self.log.clone();
      weak
        .register_on_termination(move || {
          log.push("cb:from_receive");
        })
        .expect("registration during active lend must succeed");
      let user = context.dead_letters().path().parent().with_child("user");
      let user_ref = weak.resolve_actor_ref(&user);
      context.tell(&user_ref, Kill);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("post_stop:driver");
    Ok(())
  }
}

// R5: Repeated terminate() and Drop run registered callbacks strictly once.
#[test]
fn register_on_termination_runs_once_across_repeated_terminate_and_drop() {
  let count = Arc::new(AtomicUsize::new(0));
  let mut system = new_system("CallbacksOnce");
  let counter = Arc::clone(&count);
  system
    .register_on_termination(move || {
      counter.fetch_add(1, Ordering::SeqCst);
    })
    .expect("live system accepts registration");

  system.terminate_and_run();
  assert_eq!(count.load(Ordering::SeqCst), 1);

  system.terminate_and_run();
  drop(system);
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

// R6: Dropping ActorSystem without calling terminate() runs callbacks in reverse order once.
#[test]
fn register_on_termination_runs_in_reverse_order_on_drop_without_terminate() {
  let log = Log::default();
  let system = new_system("CallbacksDrop");
  for label in ["cb:1", "cb:2", "cb:3"] {
    let log = log.clone();
    system
      .register_on_termination(move || {
        log.push(label);
      })
      .expect("live system accepts registration");
  }

  drop(system);

  assert_eq!(log.entries(), ["cb:3", "cb:2", "cb:1"]);
}

// R7: Automatic shutdown caused by /user failure runs callbacks once in reverse order after all post_stops.
#[test]
fn register_on_termination_runs_after_post_stop_when_user_guardian_fails() {
  let log = Log::default();
  let mut system = new_system("CallbacksUserFail");
  start(&mut system, "worker", &[], &log);
  system.run_until_idle();

  for label in ["cb:1", "cb:2"] {
    let log = log.clone();
    system
      .register_on_termination(move || {
        log.push(label);
      })
      .expect("live system accepts registration");
  }

  let user = system.dead_letters().path().parent().with_child("user");
  system.actor_selection(&user).tell(Kill, system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "system must terminate after /user fails");
  assert_eq!(log.entries(), ["post_stop:worker", "cb:2", "cb:1"]);

  system.terminate_and_run();
  drop(system);
  assert_eq!(log.entries(), ["post_stop:worker", "cb:2", "cb:1"]);
}

// R8: Re-entrant registration from inside a termination callback is rejected without deadlock.
#[test]
fn register_on_termination_reentrant_registration_is_rejected_without_deadlock() {
  let mut system = new_system("CallbacksReentrant");
  let weak = system.downgrade();
  let nested_ran = Arc::new(AtomicBool::new(false));
  let rejected_message = Arc::new(Mutex::new(None::<String>));

  let nested_ran_for_cb = Arc::clone(&nested_ran);
  let rejected_for_cb = Arc::clone(&rejected_message);
  system
    .register_on_termination(move || {
      let nested_flag = Arc::clone(&nested_ran_for_cb);
      let result: Result<(), RejectedExecutionError> = weak.register_on_termination(move || {
        nested_flag.store(true, Ordering::SeqCst);
      });
      let error = result.expect_err("re-entrant registration during callback must be rejected");
      *rejected_for_cb.lock().expect("rejected slot") = Some(error.to_string());
    })
    .expect("live system accepts registration");

  system.terminate_and_run();

  assert_eq!(rejected_message.lock().expect("rejected slot").as_deref(), Some("ActorSystem already terminated."));
  assert!(!nested_ran.load(Ordering::SeqCst), "nested callback must not run");
}

// R9a (D3): With FailureCatcher installed, a panic in one callback does not prevent earlier callbacks from running.
#[test]
fn register_on_termination_continues_remaining_callbacks_when_catcher_is_installed() {
  let log = Log::default();
  let mut system = new_system("CallbacksPanicCaught");

  let log1 = log.clone();
  system
    .register_on_termination(move || {
      log1.push("cb:1");
    })
    .expect("live system accepts registration");

  let log2 = log.clone();
  system
    .register_on_termination(move || {
      log2.push("cb:2:panic");
      panic!("boom");
    })
    .expect("live system accepts registration");

  let log3 = log.clone();
  system
    .register_on_termination(move || {
      log3.push("cb:3");
    })
    .expect("live system accepts registration");

  system.terminate_and_run();

  assert!(system.is_terminated(), "system must still finish terminating after caught callback panic");
  assert_eq!(log.entries(), ["cb:3", "cb:2:panic", "cb:1"]);
}

// R9b (D3): Without a FailureCatcher, a panic in a callback propagates to the caller.
#[test]
fn register_on_termination_propagates_panic_without_failure_catcher() {
  let log = Log::default();
  let mut system = ActorSystem::without_failure_catcher("CallbacksPanicUncaught", Arc::new(ChannelBoundary::new()));

  let log1 = log.clone();
  system
    .register_on_termination(move || {
      log1.push("cb:1");
    })
    .expect("live system accepts registration");

  let log2 = log.clone();
  system
    .register_on_termination(move || {
      log2.push("cb:2:panic");
      panic!("boom");
    })
    .expect("live system accepts registration");

  let log3 = log.clone();
  system
    .register_on_termination(move || {
      log3.push("cb:3");
    })
    .expect("live system accepts registration");

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }));

  assert!(outcome.is_err(), "panic must propagate when no FailureCatcher is installed");
  assert_eq!(log.entries(), ["cb:3", "cb:2:panic"]);
}

// R10: System callbacks run after all actor post_stops and do not interfere with individual actor on_termination.
#[test]
fn register_on_termination_runs_after_all_post_stops_and_preserves_actor_on_termination() {
  let log = Log::default();
  let mut system = new_system("CallbacksAndActorTermination");
  let weak = system.downgrade();

  let log_actor_cb = log.clone();
  weak.on_termination(move |actor| {
    if actor.path().name() == "solo" {
      log_actor_cb.push("actor_on_termination:solo");
    }
  });

  let solo = start(&mut system, "solo", &[], &log);
  start(&mut system, "survivor", &["leaf"], &log);
  system.run_until_idle();

  for label in ["cb:1", "cb:2"] {
    let log = log.clone();
    system
      .register_on_termination(move || {
        log.push(label);
      })
      .expect("live system accepts registration");
  }

  system.stop(&solo);
  system.run_until_idle();
  assert_eq!(log.entries(), ["post_stop:solo", "actor_on_termination:solo"]);

  system.terminate_and_run();

  assert_eq!(
    log.entries(),
    ["post_stop:solo", "actor_on_termination:solo", "post_stop:leaf", "post_stop:survivor", "cb:2", "cb:1"]
  );
}

// D4: Registering a system termination callback during an actor's post_stop is accepted and runs in reverse order.
#[test]
fn register_on_termination_during_post_stop_is_accepted_and_runs_in_reverse_order() {
  let log = Log::default();
  let registration_ok = Arc::new(AtomicBool::new(false));
  let mut system = new_system("CallbacksInPostStop");

  let log_before = log.clone();
  system
    .register_on_termination(move || {
      log_before.push("cb:before");
    })
    .expect("live system accepts registration");

  let props = Props::new({
    let log = log.clone();
    let registration_ok = Arc::clone(&registration_ok);
    move || RegistersInPostStop { name: "cleanup", log: log.clone(), registration_ok: Arc::clone(&registration_ok) }
  });
  system.actor_of_named(props, "cleanup").expect("free name");
  system.run_until_idle();

  system.terminate_and_run();

  assert!(registration_ok.load(Ordering::SeqCst), "registration during post_stop must succeed");
  assert_eq!(log.entries(), ["post_stop:cleanup", "cb:from_post_stop:cleanup", "cb:before"]);
}

/// A capture whose `Drop` calls its system back, as a capture that holds the
/// system may: from its own thread, and from another thread it waits for.
/// It records whether each call returned refused. The call from another
/// thread is refused only once the system has given its permit back; while
/// the permit is held it panics with "already borrowed", recorded as false.
struct CallsBackOnDrop {
  system: WeakActorSystem,
  reentries: Arc<Mutex<Vec<bool>>>,
}

impl Drop for CallsBackOnDrop {
  fn drop(&mut self) {
    let same_thread = self.system.register_on_termination(|| {}).is_err();
    let system = self.system.clone();
    let other_thread = thread::spawn(move || system.register_on_termination(|| {}).is_err()).join().unwrap_or(false);
    self.reentries.lock().expect("the reentries").extend([same_thread, other_thread]);
  }
}

/// Registers a callback whose capture calls the system back on a system that
/// has terminated, on another thread, and returns how often the callback ran,
/// the refusal, and what the capture's `Drop` saw from its own thread and
/// from another. `None` means the
/// registration did not return within ten seconds.
fn register_after_termination(through_weak: bool) -> Option<(usize, String, Vec<bool>)> {
  let (sender, receiver) = mpsc::channel();
  thread::spawn(move || {
    let mut system = new_system("CallbacksRefusedCapture");
    system.terminate_and_run();
    let runs = Arc::new(AtomicUsize::new(0));
    let reentries = Arc::new(Mutex::new(Vec::new()));
    let capture = CallsBackOnDrop { system: system.downgrade(), reentries: Arc::clone(&reentries) };
    let counter = Arc::clone(&runs);
    let callback = move || {
      let _capture = &capture;
      counter.fetch_add(1, Ordering::SeqCst);
    };
    let refused = if through_weak {
      system.downgrade().register_on_termination(callback)
    } else {
      system.register_on_termination(callback)
    };
    let refusal = refused.expect_err("a terminated system refuses the registration").to_string();
    let seen = reentries.lock().expect("the reentries").clone();
    drop(sender.send((runs.load(Ordering::SeqCst), refusal, seen)));
  });
  receiver.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10))).ok()
}

// #1414: a refused callback is dropped once the system has let go of its
// executor and given its permit back, so a capture whose `Drop` calls the
// system back returns, from its own thread and from another. The callback
// never runs and its capture drops once.
#[test]
fn register_on_termination_refused_drops_the_capture_after_the_system_lets_go() {
  assert_eq!(
    register_after_termination(false),
    Some((0, "ActorSystem already terminated.".to_string(), vec![true, true])),
    "the registration must return, refused, with the capture dropped once"
  );
}

#[test]
fn weak_register_on_termination_refused_drops_the_capture_after_the_system_lets_go() {
  assert_eq!(
    register_after_termination(true),
    Some((0, "ActorSystem already terminated.".to_string(), vec![true, true])),
    "the registration must return, refused, with the capture dropped once"
  );
}

// D1: WeakActorSystem::register_on_termination registers while live and rejects after termination.
#[test]
fn weak_actor_system_register_on_termination_runs_and_rejects_after_termination() {
  let log = Log::default();
  let mut system = new_system("CallbacksWeak");
  let weak = system.downgrade();

  for label in ["weak:1", "weak:2"] {
    let log = log.clone();
    weak
      .register_on_termination(move || {
        log.push(label);
      })
      .expect("weak handle registers on live system");
  }

  system.terminate_and_run();
  assert_eq!(log.entries(), ["weak:2", "weak:1"]);

  let late: Result<(), RejectedExecutionError> = weak.register_on_termination(|| {});
  let error = late.expect_err("weak handle must reject after termination");
  assert_eq!(error.to_string(), "ActorSystem already terminated.");
}

// With `jvm-exit-on-fatal-error` off, Pekko's uncaught handler calls
// `terminate()` (`ActorSystem.scala:894-896`), which runs each registered
// callback once (`ActorSystem.scala:1335-1354`). The callback runs before the
// panic reaches the caller, and a later terminate or drop does not run it again.
#[test]
fn register_on_termination_runs_callbacks_once_after_fatal_unwind() {
  let runs = Arc::new(AtomicUsize::new(0));
  let mut system = ActorSystem::without_failure_catcher("CallbacksFatalTerminate", Arc::new(ChannelBoundary::new()));
  let panicker = system.actor_of(Props::new(|| PanicsOnBoom));
  system.run_until_idle();

  let counter = Arc::clone(&runs);
  system
    .register_on_termination(move || {
      counter.fetch_add(1, Ordering::SeqCst);
    })
    .expect("live system accepts registration");

  panicker.tell("boom", system.dead_letters());
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(unwound.is_err(), "uncaught actor panic must unwind");
  system.run_until_idle();

  assert_eq!(runs.load(Ordering::SeqCst), 1, "terminate() after the fatal unwind runs the callback once");
  assert!(system.is_terminated(), "the fatal unwind terminates the system");

  let late = system.register_on_termination(|| {});
  assert_eq!(
    late.expect_err("fatal termination must close callback registration").to_string(),
    "ActorSystem already terminated."
  );

  system.terminate_and_run();
  drop(system);
  assert_eq!(runs.load(Ordering::SeqCst), 1, "a later terminate or drop does not run the callback again");
}

// try_lend anti-stranding: when termination completes during the try_lend continuation of run_until_idle,
// registered callbacks must run immediately rather than being left stranded until terminate() or drop().
#[test]
fn register_on_termination_does_not_strand_callbacks_on_try_lend_termination() {
  let log = Log::default();
  let mut system = new_system("CallbacksTryLend");
  let stream = EventStream::new(system.downgrade(), true);
  let worker = start(&mut system, "worker", &[], &log);
  stream.subscribe(Some(worker.clone()), EventClass::of::<i32>());
  stream.start_unsubscriber();
  system.run_until_idle();

  for label in ["cb:1", "cb:2"] {
    let log = log.clone();
    system
      .register_on_termination(move || {
        log.push(label);
      })
      .expect("live system accepts registration");
  }

  poison_user_guardian(&mut system, &worker);
  system.run_until_idle();

  assert!(system.is_terminated(), "system must be terminated after run_until_idle");
  assert_eq!(log.entries(), ["post_stop:worker", "cb:2", "cb:1"]);
}

// Anti-stranding: when a re-entrant call that reuses the permit occurs during an active lend that
// terminates the system, callbacks must flush when the outermost borrow exits and not be stranded.
#[test]
fn register_on_termination_does_not_strand_callbacks_on_reentrant_termination() {
  let log = Log::default();
  let mut system = new_system("CallbacksLendOrReuse");
  let partner = start(&mut system, "partner", &[], &log);
  let driver = system
    .actor_of_named(
      Props::new({
        let log = log.clone();
        move || ReentersWithPermit { partner: partner.clone(), log: log.clone() }
      }),
      "driver",
    )
    .expect("free name");
  system.run_until_idle();

  let log_init = log.clone();
  system
    .register_on_termination(move || {
      log_init.push("cb:init");
    })
    .expect("live system accepts registration");

  driver.tell("trigger", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "system must be terminated after run_until_idle");
  let entries = log.entries();
  assert!(
    entries.ends_with(&["cb:from_receive".to_string(), "cb:init".to_string()]),
    "callbacks must run in reverse order before run_until_idle returns: {entries:?}"
  );
  assert!(entries.iter().any(|entry| entry == "post_stop:driver"));
  assert!(entries.iter().any(|entry| entry == "post_stop:partner"));
}

// #2657: a panicking function reference watching a stopping actor must not
// leave the actor in the table or prevent the system from taking further
// messages and completing termination (`actor/dungeon/FaultHandling.scala:247-276`,
// `actor/ActorCell.scala:542-544`, `actor/dungeon/FaultHandling.scala:321-323`).
#[test]
fn issue2657_panicking_function_watcher_keeps_system_running_and_completes_termination() {
  struct StopSelfOrLog(Log);

  impl Actor for StopSelfOrLog {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"stop") {
        let me = context.self_ref();
        context.stop(&me);
      } else if let Some(text) = message.downcast_ref::<&'static str>() {
        self.0.push(*text);
      }
      Ok(())
    }
  }

  #[derive(Default)]
  struct DebugSink(Log);

  impl EventSink for DebugSink {
    fn publish(&self, event: &dyn LogEvent) {
      if event.level() == LogLevel::Debug {
        if let Some(msg) = event.message() {
          self.0.push(msg);
        }
      }
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup("WatchPanicCatcher", Arc::new(ChannelBoundary::new()), setup);
  let debug_sink = Arc::new(DebugSink::default());
  system.set_event_sink(Arc::clone(&debug_sink) as Arc<dyn EventSink>);

  let callbacks = Arc::new(AtomicUsize::new(0));
  system
    .register_on_termination({
      let callbacks = Arc::clone(&callbacks);
      move || {
        callbacks.fetch_add(1, Ordering::SeqCst);
      }
    })
    .expect("live system accepts registration");

  let log = Log::default();
  let first = system
    .actor_of_named(
      Props::new({
        let log = log.clone();
        move || StopSelfOrLog(log.clone())
      }),
      "first",
    )
    .expect("free name");
  let second = system
    .actor_of_named(
      Props::new({
        let log = log.clone();
        move || StopSelfOrLog(log.clone())
      }),
      "second",
    )
    .expect("free name");
  let panicking_watcher = system.function_ref("panicking-watcher", |_: Option<&ActorRef>, _: Message| {
    panic!("watcher boom");
  });
  system.watch(&panicking_watcher, &first);
  system.run_until_idle();

  first.tell("stop", first.no_sender());
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
  assert!(!unwound, "panicking watcher must not unwind to caller when failure catcher is installed");
  assert!(!system.is_terminated(), "system must stay running after panicking watcher");
  assert!(system.is_actor_terminated(&first), "first actor must be removed from actor table");

  let debugs = debug_sink.0.entries();
  assert!(
    debugs.iter().any(|entry| entry.contains(
      "dropping Failed(&str: watcher boom) from unknown child Actor[fraktor://WatchPanicCatcher/user/first#"
    )),
    "parent must drop Failed from unknown child at debug level, got: {debugs:?}"
  );

  second.tell("still-alive", second.no_sender());
  system.run_until_idle();
  assert_eq!(log.entries(), ["still-alive"]);

  let terminated = system.when_terminated();
  system.terminate_and_run();
  assert!(system.is_terminated(), "system termination must complete");
  assert!(terminated.is_completed(), "when_terminated future must complete");
  assert_eq!(callbacks.load(Ordering::SeqCst), 1, "termination callback must run once");
}

// #2657: a panicking function reference watching `/user` must not prevent
// `when_terminated`, termination callbacks, or `/system` actors' `post_stop`
// from completing without another call into the system.
#[test]
fn issue2657_panicking_function_watcher_of_user_guardian_completes_termination() {
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup("UserWatchPanic", Arc::new(ChannelBoundary::new()), setup);
  let log = Log::default();
  let callbacks = Arc::new(AtomicUsize::new(0));
  system
    .register_on_termination({
      let callbacks = Arc::clone(&callbacks);
      move || {
        callbacks.fetch_add(1, Ordering::SeqCst);
      }
    })
    .expect("live system accepts registration");

  let _daemon = system.system_actor_of(node("daemon", &[], &log), "daemon").expect("free name");
  let user_path = ActorPath::from_string("fraktor://UserWatchPanic/user").expect("valid path");
  let user = system.resolve_actor_ref(&user_path);
  let panicking_watcher = system.function_ref("user-panicking-watcher", |_: Option<&ActorRef>, _: Message| {
    panic!("user watcher boom");
  });
  system.watch(&panicking_watcher, &user);
  system.run_until_idle();

  let terminated = system.when_terminated();
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| system.terminate_and_run())).is_err();
  assert!(!unwound, "panicking /user watcher must not unwind to caller");
  assert!(system.is_terminated(), "system must terminate without another call");
  assert!(terminated.is_completed(), "when_terminated future must complete");
  assert_eq!(callbacks.load(Ordering::SeqCst), 1, "termination callback must run once");
  assert_eq!(log.entries(), ["post_stop:daemon"]);
}

// #2657: without a failure catcher, a panicking function watcher stays fatal
// and the termination that the fatal panic starts still completes.
#[test]
fn issue2657_panicking_function_watcher_without_catcher_stays_fatal_and_completes_termination() {
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let boundary = Arc::new(NoCatcherBoundary { inner: ChannelBoundary::new() });
  let mut system = ActorSystem::with_setup("WatchPanicNoCatcher", boundary, setup);
  let log = Log::default();
  let first = start(&mut system, "first", &[], &log);
  let panicking_watcher = system.function_ref("panicking-watcher", |_: Option<&ActorRef>, _: Message| {
    panic!("fatal watcher boom");
  });
  system.watch(&panicking_watcher, &first);
  system.run_until_idle();

  let terminated = system.when_terminated();
  system.stop(&first);
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
  assert!(unwound, "without a failure catcher, watcher panic must stay fatal and unwind");
  system.run_until_idle();
  assert!(system.is_terminated(), "termination started by fatal watcher panic must complete");
  assert!(terminated.is_completed(), "when_terminated future must complete");
}
