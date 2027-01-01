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

//! Replays `crates/actor/kernel/specs/impl/actor_value_drop_impl.qnt` on a real [`Executor`]
//! (#2480, #3890, #3988).
//!
//! The system runs on a thread of its own. It waits at a [`Halt`] in the code of the user
//! wherever the model has a state, and each step of a walk lets it go on to the next one. Every
//! flag that the replay compares is raised by the drop, the message or the log event itself.
//!
//! - A stop: `target` fails, and its parent stops it for that. The system waits in `post_stop`,
//!   and again where the function references of `target` stop. That is behind the end of the
//!   values and before the close of the mailbox (`dungeon/FaultHandling.scala:259-261`).
//! - A restart: `target` fails in a message or in its start, and its parent restarts it. When a
//!   frame leaves the stack while it runs, the system also waits where the parent decides on the
//!   failure of the delivery. It waits in the `post_stop` of a child that the restart stops, and in
//!   the `post_restart` of the next instance.
//! - A restart on a host without a failure catcher: the system waits in the `post_restart` of the
//!   next instance, so the panic of an old frame has not left it there.
//! - A failed start: the parent decides on it while `target` tells it, because both run on the
//!   thread of whoever starts `target`. The system waits in the start and in the decision.
//! - A refused router head: the parent makes the pool `target`, and the executor refuses a run.
//!   The system waits in the executor, and again in the drop of what the recipe holds.
//! - An unstarted child: its parent stops before it has started `target`.

use std::cell::Cell;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::JoinHandle;

use alloc::{
  boxed::Box,
  format,
  rc::Rc,
  string::{String, ToString},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::actor_value_drop_test::{children_of, parent_of_a_router, pool_of, PANICKING_DRAIN};
use super::fatal_end_test::{executor_with as executor_without_catcher, CALLING_THREAD};
use super::pooled_ticket_test::{Counter, Handling, HeldPool};
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::supervision::{FailureCause, SupervisorStrategy};
use crate::kernel::actor::Terminated;
use crate::kernel::executor::children::ChildrenHub;
use crate::kernel::tests::{assert_all_rejected, assert_rejects_broken_runs, rejected_as_named, BrokenRun};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/actor_value_drop_impl.qnt";
const SEED: &str = "0x2480";
const SAMPLES: usize = 200;
const STEPS: usize = 4;
const TARGET: &str = "target";
const DROP_PANIC: &str = "the drop of the actor panics (expected)";
const FRAME_PANIC: &str = "the drop of a frame panics (expected)";
const UNREGISTERED: &str = "received Supervise from unregistered child";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Scenario {
  StopClean,
  StopDropPanicsCatching,
  StopDropPanicsCatcherless,
  StopPostStopPanicsCatcherless,
  StopFramesPanicCatching,
  StopFramesPanicCatcherless,
  StopPostStopAndFramesPanicCatcherless,
  RestartFramesPanic,
  FailedStartFramesPanic,
  RestartWaitsForChild,
  FailedRestartFramesPanic,
  RestartFramesPanicCatcherless,
  FailedStartFramesPanicCatcherless,
  FailedRestartFramesPanicCatcherless,
  LeavingFrameUnwinds,
  LeavingFrameReturns,
  AbortRejectedHead,
  AbortUnnotedHead,
  AbortUnwindingHead,
  AbortUnstartedChild,
}

impl Scenario {
  /// Whether the system catches the panics of its actors.
  fn catches(self) -> bool {
    !matches!(
      self,
      Self::StopDropPanicsCatcherless
        | Self::StopPostStopPanicsCatcherless
        | Self::StopFramesPanicCatcherless
        | Self::StopPostStopAndFramesPanicCatcherless
        | Self::RestartFramesPanicCatcherless
        | Self::FailedStartFramesPanicCatcherless
        | Self::FailedRestartFramesPanicCatcherless
    )
  }

  /// Whether the parent hears of a start that fails.
  fn is_failed_start(self) -> bool {
    matches!(self, Self::FailedStartFramesPanic | Self::FailedStartFramesPanicCatcherless)
  }

  /// Whether the next instance pushes two more frames, and fails in its `post_restart`.
  fn is_failed_restart(self) -> bool {
    matches!(self, Self::FailedRestartFramesPanic | Self::FailedRestartFramesPanicCatcherless)
  }

  /// Whether the running frame of `target` leaves the stack, with a drop that panics.
  fn is_leaving(self) -> bool {
    matches!(self, Self::LeavingFrameUnwinds | Self::LeavingFrameReturns)
  }

  fn is_restart(self) -> bool {
    self.is_leaving()
      || self.is_failed_start()
      || self.is_failed_restart()
      || matches!(self, Self::RestartFramesPanic | Self::RestartWaitsForChild | Self::RestartFramesPanicCatcherless)
  }

  /// Whether the frames that `target` pushes in its `post_stop` panic when they are dropped.
  fn pushes_in_post_stop(self) -> bool {
    matches!(
      self,
      Self::StopFramesPanicCatching | Self::StopFramesPanicCatcherless | Self::StopPostStopAndFramesPanicCatcherless
    )
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Ready,
  DeliveryFailed,
  StartFailed,
  WaitingForChildren,
  PostRestartRuns,
  PostStopDone,
  ValuesCleared,
  ParentNotified,
  Unwound,
  Restarted,
}

/// Which panic has left the system for the thread that drives it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Escape {
  NoPanic,
  FirstFrame,
  LaterFrame,
  OtherPanic,
}

impl Escape {
  fn of(payload: &(dyn Any + Send)) -> Self {
    match payload.downcast_ref::<String>() {
      | Some(text) if *text == panic_of_frame(1) => Self::FirstFrame,
      | Some(text) if text.contains(FRAME_PANIC) => Self::LaterFrame,
      | _ => Self::OtherPanic,
    }
  }
}

/// What the drop of the frame says that goes as number `count`.
fn panic_of_frame(count: usize) -> String {
  format!("{FRAME_PANIC}, number {count}")
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  escaped: Escape,
  drop_count: usize,
  props_dropped: bool,
  stack_dropped: bool,
  stash_dropped: bool,
  failed_dropped: bool,
  parent_notified: bool,
  name_free: bool,
  error_published: bool,
  dropped_before_parent: bool,
  dropped_before_name_free: bool,
  reported_unregistered: bool,
  frames_dropped: usize,
  frame_errors: usize,
}

/// Something that has happened, once and for all.
#[derive(Default)]
struct Flag(AtomicBool);

impl Flag {
  fn raise(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn is_up(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

/// What has happened to `target`, as the code of the user and the log see it.
#[derive(Default)]
struct Probe {
  drop_count: AtomicUsize,
  props_dropped: Flag,
  stack_dropped: Flag,
  stash_dropped: Flag,
  failed_dropped: Flag,
  parent_notified: Flag,
  error_published: Flag,
  value_outlived_the_notice: Flag,
  recipe_outlived_the_name: Flag,
  reported_unregistered: Flag,
  frames_dropped: AtomicUsize,
  frame_errors: AtomicUsize,
  restarted: Flag,
}

impl Probe {
  fn all_values_are_gone(&self) -> bool {
    let flags = [&self.props_dropped, &self.stack_dropped, &self.stash_dropped, &self.failed_dropped];
    self.drop_count.load(Ordering::SeqCst) == 1 && flags.into_iter().all(Flag::is_up)
  }
}

impl EventSink for Probe {
  fn publish(&self, event: &dyn LogEvent) {
    let Some(text) = event.message() else {
      return;
    };
    if text.contains(DROP_PANIC) {
      self.error_published.raise();
    }
    if text.contains(FRAME_PANIC) {
      self.frame_errors.fetch_add(1, Ordering::SeqCst);
    }
    if text.starts_with(UNREGISTERED) {
      self.reported_unregistered.raise();
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A place in the code of the user where the system waits, once, until the walk lets it go on.
struct Halt(Mutex<Option<(Sender<()>, Receiver<()>)>>);

impl Halt {
  fn here(&self) {
    let ends = self.0.lock().unwrap().take();
    if let Some((arrived, go_on)) = ends {
      let _ = arrived.send(());
      let _ = go_on.recv();
    }
  }
}

/// The walk's end of a [`Halt`]. Its drop lets the system go on.
struct Halted {
  phase: Phase,
  arrived: Receiver<()>,
  _go_on: Sender<()>,
}

/// The halts of a system, in the order in which it comes to them.
#[derive(Default)]
struct Halts(VecDeque<Halted>);

impl Halts {
  /// Adds the halt at which the system is in `phase`.
  fn add(&mut self, phase: Phase) -> Halt {
    let (at_halt, arrived) = channel();
    let (_go_on, go_on) = channel();
    self.0.push_back(Halted { phase, arrived, _go_on });
    Halt(Mutex::new(Some((at_halt, go_on))))
  }
}

fn is_name_taken(siblings: &ChildrenHub) -> bool {
  let (_, _, is_taken) = siblings.check_named_state(TARGET);
  is_taken
}

/// What only the recipe of `target` holds.
struct Captured {
  probe: Arc<Probe>,
  siblings: Arc<ChildrenHub>,
  halt: Option<Halt>,
}

impl Captured {
  fn below(parent: &ActorRef, probe: &Arc<Probe>, halt: Option<Halt>) -> Self {
    Self { probe: Arc::clone(probe), siblings: children_of(parent), halt }
  }
}

impl Drop for Captured {
  fn drop(&mut self) {
    if !is_name_taken(&self.siblings) {
      self.probe.recipe_outlived_the_name.raise();
    }
    self.probe.props_dropped.raise();
    if let Some(halt) = &self.halt {
      halt.here();
    }
  }
}

/// A value of the user, whose drop raises one flag.
struct Mark {
  probe: Arc<Probe>,
  flag: fn(&Probe) -> &Flag,
}

impl Mark {
  fn new(probe: &Arc<Probe>, flag: fn(&Probe) -> &Flag) -> Self {
    Self { probe: Arc::clone(probe), flag }
  }
}

impl Drop for Mark {
  fn drop(&mut self) {
    (self.flag)(&self.probe).raise();
  }
}

struct Stashed {
  _mark: Mark,
}

struct Failing {
  _mark: Mark,
}

/// What a behaviour holds whose drop panics.
struct Volatile(Arc<Probe>);

impl Drop for Volatile {
  fn drop(&mut self) {
    let earlier = self.0.frames_dropped.fetch_add(1, Ordering::SeqCst);
    panic!("{}", panic_of_frame(earlier + 1));
  }
}

/// A child that `target` waits for when it restarts.
struct Dying(Arc<Halt>);

impl Actor for Dying {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.here();
    Ok(())
  }
}

/// The actor that is stopped or restarted. Its last behavior keeps a message in the stash and fails on
/// another one.
struct Target {
  scenario: Scenario,
  probe: Arc<Probe>,
  /// Where the system waits in the code of this actor, or of its child.
  halt: Option<Arc<Halt>>,
  /// How many instances the recipe has made before this one.
  earlier: usize,
}

impl Target {
  fn push_volatile_frames(&self, context: &mut ActorContext<'_>) {
    for _ in 0..2 {
      let held = Volatile(Arc::clone(&self.probe));
      context.push_behavior(move |_, _| {
        let _kept = &held;
        Ok(())
      });
    }
  }

  /// The frame leaves the stack while it runs, and goes when its delivery ends.
  fn push_leaving_frame(&self, context: &mut ActorContext<'_>) {
    let held = Volatile(Arc::clone(&self.probe));
    let panics = self.scenario == Scenario::LeavingFrameUnwinds;
    context.push_behavior(move |context, message| {
      let _kept = &held;
      if message.is::<Failing>() {
        context.pop_behavior();
        assert!(!panics, "the running frame panics (expected)");
      }
      Ok(())
    });
  }
}

impl Actor for Target {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.earlier > 0 {
      self.probe.restarted.raise();
      return Ok(());
    }
    match (self.scenario, self.halt.clone()) {
      | (scenario, Some(halt)) if scenario.is_failed_start() => halt.here(),
      | (Scenario::RestartWaitsForChild, Some(halt)) => {
        context.actor_of(Props::new(move || Dying(Arc::clone(&halt))), "dying")?;
      },
      | _ => {},
    }
    if self.scenario.pushes_in_post_stop() || self.scenario.is_restart() {
      self.push_volatile_frames(context);
    }
    let mark = Mark::new(&self.probe, |probe| &probe.stack_dropped);
    context.push_behavior(move |context, message| {
      let _kept = &mark;
      if message.is::<Stashed>() {
        context.stash()?;
      }
      if message.is::<Failing>() {
        return Err(ActorError::message("the target fails (expected)"));
      }
      Ok(())
    });
    if self.scenario.is_leaving() {
      self.push_leaving_frame(context);
    }
    if self.scenario.is_failed_start() {
      return Err(ActorError::message("the start fails (expected)"));
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let fails = self.scenario.is_failed_restart() && self.earlier == 1;
    if fails {
      self.push_volatile_frames(context);
    }
    if let Some(halt) = self.halt.as_ref().filter(|_| fails || !self.scenario.catches()) {
      halt.here();
    }
    if !fails {
      return self.pre_start(context);
    }
    Err(ActorError::message("the restart fails (expected)"))
  }

  /// The default would put the stash back into the mailbox (`actor/Stash.scala:99-101`).
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.scenario.pushes_in_post_stop() {
      self.push_volatile_frames(context);
    }
    if let Some(halt) = self.halt.as_ref().filter(|_| !self.scenario.is_restart()) {
      halt.here();
    }
    let panics = [Scenario::StopPostStopPanicsCatcherless, Scenario::StopPostStopAndFramesPanicCatcherless]
      .contains(&self.scenario);
    assert!(!panics, "post_stop panics (expected)");
    Ok(())
  }
}

impl Drop for Target {
  fn drop(&mut self) {
    if self.earlier == 0 {
      self.probe.drop_count.fetch_add(1, Ordering::SeqCst);
    }
    let panics = matches!(self.scenario, Scenario::StopDropPanicsCatching | Scenario::StopDropPanicsCatcherless);
    assert!(!panics, "{DROP_PANIC}");
  }
}

/// The parent of a `target` that has started. It watches the child that it is told of, and stops
/// or restarts a child that fails.
struct Parent {
  probe: Arc<Probe>,
  restarts: bool,
  at_failure: Option<Arc<Halt>>,
}

impl Actor for Parent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    if self.restarts {
      let at_failure = self.at_failure.clone();
      return SupervisorStrategy::default_strategy().with_decider(move |_, _| {
        if let Some(halt) = &at_failure {
          halt.here();
        }
        Directive::Restart
      });
    }
    SupervisorStrategy::stopping_strategy()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(child) = message.downcast_ref::<ActorRef>() {
      context.watch(child)?;
    }
    if message.is::<Terminated>() {
      if !self.probe.all_values_are_gone() {
        self.probe.value_outlived_the_notice.raise();
      }
      self.probe.parent_notified.raise();
    }
    Ok(())
  }
}

/// A system, the parent of `target`, and what the system does until `target` is gone.
type Setting = (Arc<Executor>, ActorRef, Box<dyn FnOnce() + Send>);

/// A system whose mailboxes run where [`Executor::run_until_idle`] is called.
fn hand_driven(catches: bool) -> Arc<Executor> {
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "ActorValueDrop")));
  let catcher = catches.then(|| Arc::new(UnwindCatcher) as Arc<dyn FailureCatcher>);
  let (scheduler, fatal) = (SchedulerSettings::defaults(), FatalErrorSettings::new(false));
  let boundary = Arc::new(ChannelBoundary::new());
  Arc::new(Executor::new_with_scheduler(root, boundary, scheduler, catcher, fatal, false))
}

/// A system without a failure catcher, whose actors run on the thread of whoever sends to them. It
/// stays open when a panic leaves it, and a hand-driven one ends.
fn catcherless() -> Arc<Executor> {
  let strategy = SupervisorStrategy::default_strategy();
  executor_without_catcher("ActorValueDrop", None, Arc::new(StdLockFactory), strategy)
}

/// A system with the parent of `target`.
fn with_parent(scenario: Scenario, probe: &Arc<Probe>, at_failure: Option<Halt>) -> (Arc<Executor>, ActorRef) {
  let (told, restarts) = (Arc::clone(probe), scenario.is_restart());
  let at_failure = at_failure.map(Arc::new);
  let recipe = Props::new(move || Parent { probe: Arc::clone(&told), restarts, at_failure: at_failure.clone() });
  let (executor, recipe) = if restarts && !scenario.catches() {
    (catcherless(), recipe.with_dispatcher(CALLING_THREAD))
  } else {
    (hand_driven(scenario.catches()), recipe)
  };
  let parent = executor.try_spawn_user(recipe, Some("parent")).unwrap();
  executor.run_until_idle();
  (executor, parent)
}

/// `target` fails, and its parent stops it for that.
fn stop_target(scenario: Scenario, probe: &Arc<Probe>, halts: &mut Halts) -> Setting {
  let (executor, parent) = with_parent(scenario, probe, None);
  let (ready, in_post_stop) = (halts.add(Phase::Ready), Arc::new(halts.add(Phase::PostStopDone)));
  let values_are_gone = halts.add(Phase::ValuesCleared);

  let captured = Captured::below(&parent, probe, None);
  let own = Arc::clone(probe);
  let recipe = Props::new(move || {
    let _kept = &captured;
    Target { scenario, probe: Arc::clone(&own), halt: Some(Arc::clone(&in_post_stop)), earlier: 0 }
  });
  let target = executor.spawn_named_child(&parent, recipe, TARGET).unwrap();
  parent.tell(target.clone(), parent.no_sender());
  let watcher = executor.add_function_ref(&parent, move |_, _| values_are_gone.here());
  let watched = executor.add_function_ref(&target, |_, _| {}).as_actor_ref();
  executor.function_ref_watch(&watcher, &watched);
  target.tell(Stashed { _mark: Mark::new(probe, |probe| &probe.stash_dropped) }, target.no_sender());
  executor.run_until_idle();

  let failing = Failing { _mark: Mark::new(probe, |probe| &probe.failed_dropped) };
  let system = Arc::clone(&executor);
  let stop = move || {
    ready.here();
    target.tell(failing, target.no_sender());
    system.run_until_idle();
  };
  (executor, parent, Box::new(stop))
}

/// The recipe of a `target` that its parent restarts. The system may wait in its code.
fn restarted_recipe(scenario: Scenario, parent: &ActorRef, probe: &Arc<Probe>, halt: Option<Halt>) -> Props {
  let captured = Captured::below(parent, probe, None);
  let (own, made, halt) = (Arc::clone(probe), AtomicUsize::new(0), halt.map(Arc::new));
  Props::new(move || {
    let _kept = &captured;
    let earlier = made.fetch_add(1, Ordering::SeqCst);
    Target { scenario, probe: Arc::clone(&own), halt: halt.clone(), earlier }
  })
}

/// `target` fails in a message, and its parent restarts it.
fn restart_target(scenario: Scenario, probe: &Arc<Probe>, halts: &mut Halts) -> Setting {
  let ready = halts.add(Phase::Ready);
  let at_failure = scenario.is_leaving().then(|| halts.add(Phase::DeliveryFailed));
  let in_target = match scenario {
    | Scenario::RestartWaitsForChild => Some(halts.add(Phase::WaitingForChildren)),
    | Scenario::FailedRestartFramesPanic
    | Scenario::RestartFramesPanicCatcherless
    | Scenario::FailedRestartFramesPanicCatcherless => Some(halts.add(Phase::PostRestartRuns)),
    | _ => None,
  };
  let (executor, parent) = with_parent(scenario, probe, at_failure);

  let mut recipe = restarted_recipe(scenario, &parent, probe, in_target);
  if !scenario.catches() {
    recipe = recipe.with_dispatcher(CALLING_THREAD);
  }
  let target = executor.spawn_named_child(&parent, recipe, TARGET).unwrap();
  executor.run_until_idle();
  let failing = Failing { _mark: Mark::new(probe, |probe| &probe.failed_dropped) };
  let system = Arc::clone(&executor);
  let restart = move || {
    ready.here();
    target.tell(failing, target.no_sender());
    system.run_until_idle();
  };
  (executor, parent, Box::new(restart))
}

/// `target` fails in its start, and its parent restarts it. The parent hears of the failure on the
/// thread that starts `target`, before the run of `target` goes on.
fn fail_start(scenario: Scenario, probe: &Arc<Probe>, pool: &HeldPool, halts: &mut Halts) -> Setting {
  let executor = if scenario.catches() { parent_of_a_router(pool).0 } else { catcherless() };
  let (ready, at_failure) = (halts.add(Phase::Ready), Arc::new(halts.add(Phase::StartFailed)));
  let told = Arc::clone(probe);
  let supervisor =
    Props::new(move || Parent { probe: Arc::clone(&told), restarts: true, at_failure: Some(Arc::clone(&at_failure)) });
  let parent = executor.try_spawn_user(supervisor.with_dispatcher(CALLING_THREAD), Some("supervisor")).unwrap();
  let recipe = restarted_recipe(scenario, &parent, probe, Some(ready)).with_dispatcher(CALLING_THREAD);
  let (system, owner) = (Arc::clone(&executor), parent.clone());
  let start = move || {
    system.spawn_named_child(&owner, recipe, TARGET).unwrap();
  };
  (executor, parent, Box::new(start))
}

/// The parent makes the pool `target`, and the executor refuses a run: the first one of the head,
/// or the first one of its routee, which starts before the parent notes the head.
fn refuse_head(scenario: Scenario, probe: &Arc<Probe>, pool: &HeldPool, halts: &mut Halts) -> Setting {
  let (executor, parent) = parent_of_a_router(pool);
  let refused = halts.add(Phase::Ready);
  let captured = Captured::below(&parent, probe, Some(halts.add(Phase::ValuesCleared)));
  let (size, accepted) = match scenario {
    | Scenario::AbortRejectedHead => (1, Some(Handling::Keep)),
    | Scenario::AbortUnnotedHead => (1, None),
    | _ => (0, None),
  };
  // The dispatcher offers a run twice (`dispatch/Dispatcher.scala:146-171`).
  let refusal = [Handling::RefuseAfter(Box::new(move || refused.here())), Handling::Refuse];
  pool.next.lock().unwrap().extend(accepted.into_iter().chain(refusal));

  let mut recipe = Props::empty().with_router(pool_of(size, captured));
  if scenario == Scenario::AbortUnwindingHead {
    recipe = recipe.with_mailbox(PANICKING_DRAIN);
  }
  let (system, owner) = (Arc::clone(&executor), parent.clone());
  let create = move || drop(system.spawn_named_child(&owner, recipe, TARGET));
  (executor, parent, Box::new(create))
}

/// The parent stops before it has started its new child `target`.
fn end_parent_first(probe: &Arc<Probe>, halts: &mut Halts) -> Setting {
  let executor = hand_driven(true);
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  executor.run_until_idle();
  let ready = halts.add(Phase::Ready);
  let captured = Captured::below(&parent, probe, Some(halts.add(Phase::ValuesCleared)));

  executor.stop(&parent);
  let recipe = Props::new(move || {
    let _kept = &captured;
    Counter(Arc::default())
  });
  executor.spawn_named_child(&parent, recipe, TARGET).unwrap();
  let system = Arc::clone(&executor);
  let stop = move || {
    ready.here();
    system.run_until_idle();
  };
  (executor, parent, Box::new(stop))
}

/// A system on its own thread, which stands at one of its halts or has come to its end.
struct Harness {
  executor: Arc<Executor>,
  pool: HeldPool,
  siblings: Arc<ChildrenHub>,
  probe: Arc<Probe>,
  phase: Phase,
  escaped: Escape,
  here: Option<Halted>,
  next: Halts,
  /// Answers which panic has left the system.
  worker: Option<JoinHandle<Escape>>,
}

impl Harness {
  fn new(scenario: Scenario) -> Self {
    let (probe, pool, mut next) = (Arc::new(Probe::default()), HeldPool::default(), Halts::default());
    let (executor, parent, work) = match scenario {
      | Scenario::StopClean
      | Scenario::StopDropPanicsCatching
      | Scenario::StopDropPanicsCatcherless
      | Scenario::StopPostStopPanicsCatcherless
      | Scenario::StopFramesPanicCatching
      | Scenario::StopFramesPanicCatcherless
      | Scenario::StopPostStopAndFramesPanicCatcherless => stop_target(scenario, &probe, &mut next),
      | Scenario::RestartFramesPanic
      | Scenario::RestartWaitsForChild
      | Scenario::FailedRestartFramesPanic
      | Scenario::RestartFramesPanicCatcherless
      | Scenario::FailedRestartFramesPanicCatcherless
      | Scenario::LeavingFrameUnwinds
      | Scenario::LeavingFrameReturns => restart_target(scenario, &probe, &mut next),
      | Scenario::FailedStartFramesPanic | Scenario::FailedStartFramesPanicCatcherless => {
        fail_start(scenario, &probe, &pool, &mut next)
      },
      | Scenario::AbortRejectedHead | Scenario::AbortUnnotedHead | Scenario::AbortUnwindingHead => {
        refuse_head(scenario, &probe, &pool, &mut next)
      },
      | Scenario::AbortUnstartedChild => end_parent_first(&probe, &mut next),
    };
    executor.set_event_sink(Arc::clone(&probe) as Arc<dyn EventSink>);
    let worker = Some(thread::spawn(move || match catch_unwind(AssertUnwindSafe(work)) {
      | Ok(()) => Escape::NoPanic,
      | Err(payload) => Escape::of(payload.as_ref()),
    }));
    let siblings = children_of(&parent);
    let (phase, escaped) = (Phase::Ready, Escape::NoPanic);
    let mut harness = Self { executor, pool, siblings, probe, phase, escaped, here: None, next, worker };
    harness.go_on();
    harness
  }

  /// Lets the system go on to its next halt, or to its end behind the last one.
  fn go_on(&mut self) {
    drop(self.here.take());
    if let Some(next) = self.next.0.pop_front() {
      let arrived = next.arrived.recv_timeout(dilated(Duration::from_secs(10)));
      arrived.unwrap_or_else(|error| panic!("the system does not come to {:?}: {error}", next.phase));
      self.phase = next.phase;
      self.here = Some(next);
      return;
    }
    let worker = self.worker.take().expect("the walk goes on behind the end of the system");
    self.escaped = worker.join().expect("the thread catches the panic of the system");
    self.executor.run_until_idle();
    while self.pool.run_next() {}
    self.phase = match (self.probe.restarted.is_up(), self.escaped) {
      | (true, _) => Phase::Restarted,
      | (false, Escape::NoPanic) => Phase::ParentNotified,
      | (false, _) => Phase::Unwound,
    };
  }

  fn go_to_the_end(&mut self) {
    while self.worker.is_some() {
      self.go_on();
    }
  }

  fn seen(&self) -> Seen {
    let probe = &self.probe;
    Seen {
      phase: self.phase,
      escaped: self.escaped,
      drop_count: probe.drop_count.load(Ordering::SeqCst),
      props_dropped: probe.props_dropped.is_up(),
      stack_dropped: probe.stack_dropped.is_up(),
      stash_dropped: probe.stash_dropped.is_up(),
      failed_dropped: probe.failed_dropped.is_up(),
      parent_notified: probe.parent_notified.is_up(),
      name_free: !is_name_taken(&self.siblings),
      error_published: probe.error_published.is_up(),
      dropped_before_parent: !probe.value_outlived_the_notice.is_up(),
      dropped_before_name_free: !probe.recipe_outlived_the_name.is_up(),
      reported_unregistered: probe.reported_unregistered.is_up(),
      frames_dropped: probe.frames_dropped.load(Ordering::SeqCst),
      frame_errors: probe.frame_errors.load(Ordering::SeqCst),
    }
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    drop(self.here.take());
    self.next.0.clear();
    if let Some(worker) = self.worker.take() {
      let outcome = worker.join();
      assert!(outcome.is_ok() || thread::panicking(), "the thread catches the panic of the system");
    }
    self.executor.force_release();
  }
}

#[derive(Debug, Deserialize)]
struct Model {
  seen: Seen,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(from = "Vars")]
struct Observed(Seen);

#[derive(Debug, Deserialize)]
struct Vars {
  state: Model,
}

impl From<Vars> for Observed {
  fn from(Vars { state }: Vars) -> Self {
    Self(state.seen)
  }
}

#[derive(Default)]
struct ValueDropDriver {
  harness: Option<Harness>,
  walked: Rc<Cell<[usize; 20]>>,
}

impl State<ValueDropDriver> for Observed {
  fn from_driver(driver: &ValueDropDriver) -> MbtResult<Self> {
    let harness = driver.harness.as_ref().ok_or_else(|| io::Error::other("walk begins with `init`"))?;
    Ok(Self(harness.seen()))
  }
}

fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> MbtResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("`init` picks `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for ValueDropDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      let scenario: Scenario = picked(step, "scenario")?;
      let mut walked = self.walked.get();
      walked[scenario as usize] += 1;
      self.walked.set(walked);
      self.harness = Some(Harness::new(scenario));
      return Ok(());
    }
    let harness = self.harness.as_mut().ok_or_else(|| io::Error::other("walk begins with `init`"))?;
    match action {
      | "runPostStop"
      | "clearForTermination"
      | "notifyParent"
      | "failDelivery"
      | "restartActor"
      | "failStart"
      | "startAgain"
      | "waitForChildren"
      | "finishRestart"
      | "runPostRestart"
      | "failPostRestart"
      | "endPostRestart"
      | "dropAbortedCell"
      | "freeAbortedName" => harness.go_on(),
      // The system comes to the same place, but with other counts.
      | "mutantOneErrorForEachStack" | "mutantUnwindKeepsFrames" => harness.go_on(),
      // The model is not where the delivery ends: the process has gone, or the actor goes on.
      | "mutantLeavingFrameAbortsTheUnwind" | "mutantReturnedFramePanicStaysInside" => harness.go_on(),
      // The model is in the same place, and still has the stack that the system has dropped.
      | "mutantFailedStartKeepsItsStack" | "mutantOldStackOutlivesTheWait" | "mutantOldStackOutlivesPostRestart" => {
        harness.go_on();
      },
      // The model has ended, and the system still goes on with the restart or with the failure.
      | "mutantUnwindSkipsTheRestart" | "mutantUnwindSkipsTheSupervisor" => harness.go_on(),
      // The system comes to the same end, but with another panic.
      | "mutantSecondPanicEscapes" => harness.go_on(),
      // A broken order claims to be at the end, so the system goes there too.
      | "mutantValueGoesAfterTheParent"
      | "mutantCleanupDropsTwice"
      | "mutantUnwindTellsTheParentFirst"
      | "mutantPanicOfTheValueStopsTheEnd"
      | "mutantAbortedHeadFreesNameBeforeDrop"
      | "mutantUnnotedHeadFreesNameBeforeDrop"
      | "mutantParentIsToldBeforeTheNameIsFree"
      | "mutantUnwindingAbortKeepsTheName"
      | "mutantSecondFrameStopsTheEnd"
      | "mutantUnwindingPostStopAborts"
      | "mutantOldFramesStopTheRestart" => harness.go_to_the_end(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ValueDropDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("actor_value_drop_impl")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("actor_value_drop {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = ValueDropDriver::default();
  let walked = Rc::clone(&driver.walked);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the system leaves the model: {:#}", outcome.unwrap_err());
  let walked = walked.get();
  assert!(walked.iter().all(|count| *count > 0), "every scenario must be exercised: {walked:?}");
}

/// Whether the system is in the state of the model but for what the broken order gets wrong.
type Differs = fn(&Observed, &Observed) -> bool;

fn rejects_each_mutant(mode: ReplayMode) {
  let values_go_first: Differs = |model, system| {
    let before_the_parent = Seen {
      drop_count: 1,
      props_dropped: true,
      stack_dropped: true,
      stash_dropped: true,
      failed_dropped: true,
      dropped_before_parent: true,
      dropped_before_name_free: true,
      ..model.0
    };
    system.0 == before_the_parent
  };
  let value_goes_once: Differs =
    |model, system| system.0 == Seen { drop_count: 1, dropped_before_parent: true, ..model.0 };
  let end_goes_on: Differs = |model, system| {
    let to_the_parent = Seen {
      phase: Phase::ParentNotified,
      props_dropped: true,
      stack_dropped: true,
      stash_dropped: true,
      failed_dropped: true,
      parent_notified: true,
      name_free: true,
      ..model.0
    };
    system.0 == to_the_parent
  };
  let recipe_goes_first: Differs =
    |model, system| system.0 == Seen { props_dropped: true, dropped_before_name_free: true, ..model.0 };
  let child_is_unknown: Differs = |model, system| system.0 == Seen { reported_unregistered: true, ..model.0 };
  let name_is_free: Differs =
    |model, system| system.0 == Seen { name_free: true, reported_unregistered: true, ..model.0 };

  let mutants = [
    ("mutantValueGoesAfterTheParent", "mutantStepValueGoesAfterTheParent", values_go_first),
    ("mutantCleanupDropsTwice", "mutantStepCleanupDropsTwice", value_goes_once),
    ("mutantUnwindTellsTheParentFirst", "mutantStepUnwindTellsTheParentFirst", values_go_first),
    ("mutantPanicOfTheValueStopsTheEnd", "mutantStepPanicOfTheValueStopsTheEnd", end_goes_on),
    ("mutantAbortedHeadFreesNameBeforeDrop", "mutantStepAbortedHeadFreesNameBeforeDrop", recipe_goes_first),
    ("mutantUnnotedHeadFreesNameBeforeDrop", "mutantStepUnnotedHeadFreesNameBeforeDrop", recipe_goes_first),
    ("mutantParentIsToldBeforeTheNameIsFree", "mutantStepParentIsToldBeforeTheNameIsFree", child_is_unknown),
    ("mutantUnwindingAbortKeepsTheName", "mutantStepUnwindingAbortKeepsTheName", name_is_free),
  ];
  assert_all_rejected(mutants.map(|(mutant, step, differs)| {
    rejected_as_named(mutant, ValueDropDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

/// The controls whose frames panic. The first and the last two of them abort the process, as the
/// system did when it dropped a stack as one value (#3890).
fn rejects_each_frame_mutant(mode: ReplayMode) {
  let end_goes_on: Differs = |model, system| {
    let to_the_parent = Seen {
      phase: Phase::ParentNotified,
      props_dropped: true,
      stack_dropped: true,
      stash_dropped: true,
      failed_dropped: true,
      parent_notified: true,
      name_free: true,
      frames_dropped: 4,
      frame_errors: 4,
      ..model.0
    };
    system.0 == to_the_parent
  };
  let each_frame_is_reported: Differs = |model, system| system.0 == Seen { frame_errors: 4, ..model.0 };
  let each_frame_goes: Differs = |model, system| system.0 == Seen { frames_dropped: 4, ..model.0 };
  let unwind_goes_on: Differs = |model, system| {
    let to_the_parent = Seen {
      escaped: Escape::OtherPanic,
      props_dropped: true,
      stack_dropped: true,
      stash_dropped: true,
      failed_dropped: true,
      parent_notified: true,
      name_free: true,
      frames_dropped: 4,
      ..model.0
    };
    system.0 == to_the_parent
  };
  let restart_goes_on: Differs = |model, system| {
    system.0 == Seen { phase: Phase::Restarted, stack_dropped: true, failed_dropped: true, frame_errors: 2, ..model.0 }
  };

  let mutants = [
    ("mutantSecondFrameStopsTheEnd", "mutantStepSecondFrameStopsTheEnd", end_goes_on),
    ("mutantOneErrorForEachStack", "mutantStepOneErrorForEachStack", each_frame_is_reported),
    ("mutantUnwindKeepsFrames", "mutantStepUnwindKeepsFrames", each_frame_goes),
    ("mutantUnwindingPostStopAborts", "mutantStepUnwindingPostStopAborts", unwind_goes_on),
    ("mutantOldFramesStopTheRestart", "mutantStepOldFramesStopTheRestart", restart_goes_on),
  ];
  assert_all_rejected(mutants.map(|(mutant, step, differs)| {
    rejected_as_named(mutant, ValueDropDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

/// The controls of a frame that has left the stack while it ran. The delivery fails, and nothing
/// but the phase is wrong in them. The first one is the system without the guard in the drop of
/// `RunningRestore`, which then aborts the process.
fn rejects_each_leaving_frame_mutant(mode: ReplayMode) {
  let delivery_fails: Differs = |model, system| {
    model.0.phase == Phase::Unwound
      && system.0 == Seen { phase: Phase::DeliveryFailed, frames_dropped: 1, frame_errors: 0, ..model.0 }
  };
  let panic_fails_the_delivery: Differs = |model, system| {
    model.0.phase == Phase::Ready
      && system.0 == Seen { phase: Phase::DeliveryFailed, frames_dropped: 1, frame_errors: 0, ..model.0 }
  };

  let controls = [
    BrokenRun {
      run: "mutantStepLeavingFrameAbortsTheUnwind",
      step: 1,
      at: "mutantLeavingFrameAbortsTheUnwind",
      differs: delivery_fails,
    },
    BrokenRun {
      run: "mutantStepReturnedFramePanicStaysInside",
      step: 1,
      at: "mutantReturnedFramePanicStaysInside",
      differs: panic_fails_the_delivery,
    },
  ];
  assert_rejects_broken_runs(&controls, ValueDropDriver::default, |step, driver| replay(step, driver, mode));
}

/// The controls that keep a stack longer than `clearActorFields` does: until the supervisor has
/// decided on a failed start, over the wait for a child, and over `post_restart`. The system was
/// like that before #3988.
fn rejects_each_late_stack_mutant(mode: ReplayMode) {
  let stack_has_gone: Differs = |model, system| {
    system.0 == Seen { stack_dropped: true, frames_dropped: 2, frame_errors: 2, ..model.0 }
      && (model.0.stack_dropped, model.0.frames_dropped, model.0.frame_errors) == (false, 0, 0)
  };
  let controls = [
    ("mutantStepFailedStartKeepsItsStack", "mutantFailedStartKeepsItsStack"),
    ("mutantStepOldStackOutlivesTheWait", "mutantOldStackOutlivesTheWait"),
    ("mutantStepOldStackOutlivesPostRestart", "mutantOldStackOutlivesPostRestart"),
  ]
  .map(|(run, at)| BrokenRun { run, step: 1, at, differs: stack_has_gone });
  assert_rejects_broken_runs(&controls, ValueDropDriver::default, |step, driver| replay(step, driver, mode));
}

/// The controls of a host without a failure catcher. In the first two the panic of a frame leaves at
/// once, without the rest of the restart or of the failed start. In the last one the caller gets the
/// panic of a later frame.
fn rejects_each_early_unwind_mutant(mode: ReplayMode) {
  let restart_goes_on: Differs = |model, system| {
    model.0.phase == Phase::Unwound
      && system.0 == Seen { phase: Phase::PostRestartRuns, escaped: Escape::NoPanic, drop_count: 1, ..model.0 }
  };
  let supervisor_hears: Differs = |model, system| {
    model.0.phase == Phase::Unwound
      && system.0 == Seen { phase: Phase::StartFailed, escaped: Escape::NoPanic, ..model.0 }
  };
  let first_panic_leaves: Differs = |model, system| {
    model.0.escaped == Escape::LaterFrame && system.0 == Seen { escaped: Escape::FirstFrame, ..model.0 }
  };
  let controls = [
    ("mutantStepUnwindSkipsTheRestart", 1, "mutantUnwindSkipsTheRestart", restart_goes_on),
    ("mutantStepUnwindSkipsTheSupervisor", 1, "mutantUnwindSkipsTheSupervisor", supervisor_hears),
    ("mutantStepSecondPanicEscapes", 2, "mutantSecondPanicEscapes", first_panic_leaves),
  ]
  .map(|(run, step, at, differs)| BrokenRun { run, step, at, differs });
  assert_rejects_broken_runs(&controls, ValueDropDriver::default, |step, driver| replay(step, driver, mode));
}

#[test]
fn actor_value_drop_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn actor_value_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
  rejects_each_frame_mutant(ReplayMode::Cache);
  rejects_each_leaving_frame_mutant(ReplayMode::Cache);
  rejects_each_late_stack_mutant(ReplayMode::Cache);
  rejects_each_early_unwind_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_value_drop_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_value_drop_rejects_each_mutant() {
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  rejects_each_mutant(mode);
  rejects_each_frame_mutant(mode);
  rejects_each_leaving_frame_mutant(mode);
  rejects_each_late_stack_mutant(mode);
  rejects_each_early_unwind_mutant(mode);
}
