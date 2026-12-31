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

//! Behaviours that panic when they are dropped (#3890). An actor may have several of them on its
//! stack, and a second panic while the first one unwinds would abort the process. So every case
//! runs in a child process of this binary, whose end is part of what the test checks.
//!
//! Pekko only forgets the stack (`ActorCell.scala:737-740`), and no failure of the actor's code
//! keeps the end of an actor from its parent (`dungeon/FaultHandling.scala:247-276`).

use std::any::Any;
use std::env;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::process::Command;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::support::NoCatcherBoundary;

const IN_CHILD: &str = "FRAKTOR_BEHAVIOR_STACK_DROP_CHILD";

fn soon() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let name = match module_path!().split_once("::") {
    | Some((_, module)) => format!("{module}::{name}"),
    | None => name.to_string(),
  };
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// What the drops and the log have told, in their order.
#[derive(Clone, Default)]
struct Notes {
  dropped: Arc<Mutex<Vec<&'static str>>>,
  errors: Arc<Mutex<Vec<String>>>,
}

impl Notes {
  fn dropped(&self) -> Vec<&'static str> {
    self.dropped.lock().unwrap().clone()
  }

  /// How many error events tell the panic of each frame in `names`.
  fn errors_of<const N: usize>(&self, names: [&str; N]) -> [usize; N] {
    let errors = self.errors.lock().unwrap();
    names.map(|name| errors.iter().filter(|error| error.contains(&panic_of(name))).count())
  }
}

impl EventSink for Notes {
  fn publish(&self, event: &dyn LogEvent) {
    self.errors.lock().unwrap().extend(event.message().map(ToString::to_string));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn panic_of(name: &str) -> String {
  format!("the drop of frame {name} panics (expected)")
}

/// What a behaviour holds. Its drop panics.
struct Held {
  name: &'static str,
  notes: Notes,
}

impl Drop for Held {
  fn drop(&mut self) {
    self.notes.dropped.lock().unwrap().push(self.name);
    panic!("{}", panic_of(self.name));
  }
}

/// A behaviour that keeps a [`Held`], and obeys the message it gets.
fn frame(
  name: &'static str,
  notes: &Notes,
) -> impl FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send + 'static {
  let held = Held { name, notes: notes.clone() };
  move |context, message| {
    // The closure keeps all of `held`, not only the field that it reads.
    let held = &held;
    match message.downcast_ref::<&str>().copied() {
      | Some("stop") => context.stop(&context.self_ref()),
      | Some("fail") => return Err(ActorError::message("the target fails (expected)")),
      | Some("leave and panic") => {
        context.pop_behavior();
        panic!("the running frame panics (expected)");
      },
      | Some("ping") => context.tell(&context.sender(), held.name),
      | _ => {},
    }
    Ok(())
  }
}

/// Where an actor pushes its behaviours, and what goes wrong there.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Case {
  Receive,
  FailedStart,
  FailedRestart,
  WaitForChild,
  PostStop,
  PanickingPostStop,
}

struct Target {
  case: Case,
  notes: Notes,
}

impl Target {
  fn push(&self, context: &mut ActorContext<'_>, names: [&'static str; 2]) {
    for name in names {
      context.push_behavior(frame(name, &self.notes));
    }
  }
}

/// A child of the target, which notes its end where the drops note theirs.
struct Dying(Notes);

impl Actor for Dying {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.dropped.lock().unwrap().push("the child stops");
    Ok(())
  }
}

impl Actor for Target {
  /// Its hook runs while a restart waits for the child, behind the end of the old stack.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let notes = self.notes.clone();
    SupervisorStrategy::default_strategy()
      .with_child_terminated(move |context, _, _| context.push_behavior(frame("late", &notes)))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.case == Case::FailedStart {
      self.push(context, ["one", "two"]);
      return Err(ActorError::message("the start fails (expected)"));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("start a child") => {
        let notes = self.notes.clone();
        context.actor_of(Props::new(move || Dying(notes.clone())), "dying")?;
      },
      | Some("push") => self.push(context, ["one", "two"]),
      | Some("push and replace") => {
        self.push(context, ["one", "two"]);
        context.change_behavior(frame("replacement", &self.notes));
      },
      | Some("ping") => context.tell(&context.sender(), "receive"),
      | _ => {},
    }
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if self.case == Case::FailedRestart {
      self.push(context, ["three", "four"]);
      return Err(ActorError::message("the restart fails (expected)"));
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if matches!(self.case, Case::PostStop | Case::PanickingPostStop) {
      self.push(context, ["three", "four"]);
    }
    assert!(self.case != Case::PanickingPostStop, "post_stop panics (expected)");
    Ok(())
  }
}

/// Starts the target and watches it, sends it each message of the test, and tells the test the
/// answers and the end.
struct Parent {
  target: Props,
  child: Option<ActorRef>,
  heard: mpsc::Sender<&'static str>,
}

impl Parent {
  /// The test may have ended meanwhile.
  fn tell_the_test(&self, text: &'static str) {
    match self.heard.send(text) {
      | Ok(()) | Err(_) => {},
    }
  }
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.target.clone(), "target")?;
    context.watch(&child)?;
    self.child = Some(child);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let child = self.child.as_ref().expect("the parent has started its child");
    if message.is::<Terminated>() {
      self.tell_the_test("terminated");
    } else if context.sender() == *child {
      self.tell_the_test(message.downcast_ref::<&str>().expect("the target answers with a text"));
    } else if let Some(order) = message.downcast_ref::<&'static str>() {
      child.tell(*order, context.self_ref());
    }
    Ok(())
  }
}

struct Stage {
  system: ActorSystem,
  parent: ActorRef,
  notes: Notes,
  heard: mpsc::Receiver<&'static str>,
}

impl Stage {
  fn on(mut system: ActorSystem, case: Case) -> Self {
    let notes = Notes::default();
    system.set_event_sink(Arc::new(notes.clone()));
    let (tell, heard) = mpsc::channel();
    let own = notes.clone();
    let target = Props::new(move || Target { case, notes: own.clone() });
    let parent =
      system.actor_of(Props::new(move || Parent { target: target.clone(), child: None, heard: tell.clone() }));
    Self { system, parent, notes, heard }
  }

  /// The actors run on threads of a pool, whose fatal end would be the end of the process.
  fn with_pool(case: Case) -> Self {
    let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
    Self::on(ActorSystem::with_setup("BehaviorStackDrop", Arc::new(ChannelBoundary::new()), setup), case)
  }

  /// The actors run where the test drives them, one after another, and a panic fails its actor.
  fn hand_driven(case: Case) -> Self {
    let mut stage = Self::on(ActorSystem::new("BehaviorStackDrop", Arc::new(ChannelBoundary::new())), case);
    stage.system.run_until_idle();
    stage
  }

  /// The actors run where the test drives them, and a panic goes to the test.
  fn without_catcher(case: Case) -> Self {
    let mut stage = Self::on(ActorSystem::new("BehaviorStackDrop", Arc::new(NoCatcherBoundary::new())), case);
    stage.system.run_until_idle();
    stage
  }

  fn order(&self, orders: &[&'static str]) {
    for order in orders {
      self.parent.tell(*order, self.parent.no_sender());
    }
  }

  fn hears(&self, expected: &str) {
    assert_eq!(self.heard.recv_timeout(soon()), Ok(expected), "what the parent hears; the log: {:?}", self.log());
  }

  fn log(&self) -> Vec<String> {
    self.notes.errors.lock().unwrap().clone()
  }

  /// Drives the system, which a panic leaves, and returns its text.
  fn panic_of_the_run(&mut self) -> String {
    let payload = catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).expect_err("a panic leaves the run");
    let text = payload.downcast_ref::<String>().cloned();
    text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("the panic has a text")
  }
}

#[test]
fn the_parent_hears_of_the_end_of_an_actor_whose_frames_panic() {
  in_a_child_process("the_parent_hears_of_the_end_of_an_actor_whose_frames_panic", || {
    let mut stage = Stage::with_pool(Case::PostStop);
    stage.order(&["push", "stop"]);
    stage.hears("terminated");
    assert_eq!(stage.notes.dropped(), ["two", "one", "four", "three"], "each frame goes, the head of a stack first");
    assert_eq!(stage.notes.errors_of(["one", "two", "three", "four"]), [1; 4], "the log: {:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn an_actor_whose_old_frames_panic_restarts() {
  in_a_child_process("an_actor_whose_old_frames_panic_restarts", || {
    let mut stage = Stage::with_pool(Case::Receive);
    stage.order(&["push", "fail", "ping"]);
    stage.hears("receive");
    assert_eq!(stage.notes.dropped(), ["two", "one"], "each frame goes");
    assert_eq!(stage.notes.errors_of(["one", "two"]), [1; 2], "the log: {:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn the_parent_hears_of_a_failed_start_whose_frames_panic() {
  in_a_child_process("the_parent_hears_of_a_failed_start_whose_frames_panic", || {
    let mut stage = Stage::with_pool(Case::FailedStart);
    stage.hears("terminated");
    assert_eq!(stage.notes.dropped(), ["two", "one"], "each frame goes");
    assert_eq!(stage.notes.errors_of(["one", "two"]), [1; 2], "the log: {:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn a_frame_that_leaves_and_panics_fails_its_actor_with_its_own_panic() {
  in_a_child_process("a_frame_that_leaves_and_panics_fails_its_actor_with_its_own_panic", || {
    let mut stage = Stage::with_pool(Case::Receive);
    stage.order(&["push", "leave and panic", "ping"]);
    stage.hears("receive");
    assert_eq!(stage.notes.dropped(), ["two", "one"], "each frame goes");
    assert!(stage.log().iter().any(|error| error.contains("the running frame panics (expected)")), "{:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

/// `change_behavior` drops the old head, whose panic fails the actor. The restart drops the rest.
#[test]
fn a_replaced_frame_and_its_replacement_may_both_panic() {
  in_a_child_process("a_replaced_frame_and_its_replacement_may_both_panic", || {
    let mut stage = Stage::with_pool(Case::Receive);
    stage.order(&["push and replace", "ping"]);
    stage.hears("receive");
    assert_eq!(stage.notes.dropped(), ["two", "replacement", "one"], "each frame goes");
    assert_eq!(stage.notes.errors_of(["two", "replacement", "one"]), [1; 3], "the log: {:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn the_parent_hears_of_a_failed_restart_whose_frames_panic() {
  in_a_child_process("the_parent_hears_of_a_failed_restart_whose_frames_panic", || {
    let mut stage = Stage::with_pool(Case::FailedRestart);
    stage.order(&["push", "fail"]);
    stage.hears("terminated");
    assert_eq!(stage.notes.dropped(), ["two", "one", "four", "three"], "each frame goes, the old stack first");
    assert_eq!(stage.notes.errors_of(["one", "two", "three", "four"]), [1; 4], "the log: {:?}", stage.log());
    drop(stage.system.terminate_and_run());
  });
}

/// `faultRecreate` empties the stack before it waits for the children
/// (`dungeon/FaultHandling.scala:109-114`), and `newActor` empties it again
/// (`ActorCell.scala:644`): a behaviour that the hook for a stopped child installs during the
/// wait does not come to the next instance.
#[test]
fn the_old_frames_go_before_a_restart_waits_for_a_child() {
  in_a_child_process("the_old_frames_go_before_a_restart_waits_for_a_child", || {
    let mut stage = Stage::hand_driven(Case::WaitForChild);
    stage.order(&["start a child", "push", "fail", "ping"]);
    stage.system.run_until_idle();
    assert_eq!(stage.notes.dropped(), ["two", "one", "the child stops", "late"], "the old stack goes before the wait");
    assert_eq!(stage.notes.errors_of(["one", "two", "late"]), [1; 3], "the log: {:?}", stage.log());
    stage.hears("receive");
    drop(stage.system.terminate_and_run());
  });
}

/// The caller gets the panic of the first frame, and the others stay inside.
#[test]
fn the_frames_behind_one_that_unwinds_go_too() {
  in_a_child_process("the_frames_behind_one_that_unwinds_go_too", || {
    let mut stage = Stage::without_catcher(Case::PostStop);
    stage.order(&["push", "stop"]);
    assert_eq!(stage.panic_of_the_run(), panic_of("two"));
    assert_eq!(stage.notes.dropped(), ["two", "one", "four", "three"], "each frame goes");
    stage.system.run_until_idle();
    stage.hears("terminated");
  });
}

/// The frames that `post_stop` has pushed go while its panic unwinds.
#[test]
fn the_frames_of_a_post_stop_that_unwinds_go_too() {
  in_a_child_process("the_frames_of_a_post_stop_that_unwinds_go_too", || {
    let mut stage = Stage::without_catcher(Case::PanickingPostStop);
    stage.order(&["push", "stop"]);
    assert_eq!(stage.panic_of_the_run(), "post_stop panics (expected)");
    assert_eq!(stage.notes.dropped(), ["four", "three", "two", "one"], "each frame goes");
    stage.system.run_until_idle();
    stage.hears("terminated");
  });
}
