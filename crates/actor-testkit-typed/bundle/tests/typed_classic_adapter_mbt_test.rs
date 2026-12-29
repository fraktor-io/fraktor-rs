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

//! MBT replay of `crates/actor-typed/kernel/specs/interface/typed_classic_adapter_contract.qnt`
//! (#1882) against the public adapter of `fraktor-actor-typed-kernel`.
//!
//! A typed parent started through `ClassicActorContextOps::spawn_anonymous`,
//! next to a classic sibling under an all-for-one strategy, starts a classic
//! child with `TypedActorContextOps::actor_of` and a typed child with
//! `spawn_anonymous`; the test tells them through `to_typed`,
//! `to_classic` and typed references, and drives the system to rest after
//! each action, then compares what it observes with the run's state.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::panic::panic_any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause, RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{
  classic::{ClassicActorContextOps, ClassicActorRefOps},
  typed::{TypedActorContextOps, TypedActorRefOps},
};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy as TypedStrategy};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::TestError;
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  classic_status: String,
  classic_starts: usize,
  adapted_starts: usize,
  typed_status: String,
  signals: Vec<String>,
  handled: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  classic_status: String,
  classic_starts: usize,
  adapted_starts: usize,
  typed_status: String,
  signals: Vec<String>,
  handled: Vec<String>,
}

#[derive(Clone, Copy, Debug)]
enum Child {
  Classic,
  Typed,
}

#[derive(Clone, Debug)]
enum ParentCmd {
  Hello(&'static str),
  SpawnClassic,
  SpawnFailingClassicWatched,
  SpawnTyped { supervised: bool },
  Watch(Child),
  ArmRespawn,
  Stop(Child),
}

#[derive(Clone, Debug)]
enum TypedChildMsg {
  Hello(&'static str),
  Fail,
  Throw(Arc<TestError>),
}

#[derive(Default)]
struct Shared {
  classic: Mutex<Option<ClassicActorRef>>,
  typed: Mutex<Option<ActorRef<TypedChildMsg>>>,
  classic_starts: AtomicUsize,
  adapted_starts: AtomicUsize,
  respawn: AtomicBool,
  thrown: Mutex<Option<Arc<TestError>>>,
  signals: Mutex<Vec<String>>,
  handled: Mutex<Vec<String>>,
}

impl Shared {
  fn handled(&self, label: &str) {
    self.handled.lock().unwrap().push(label.to_owned());
  }

  fn classic(&self) -> ClassicActorRef {
    self.classic.lock().unwrap().clone().expect("the classic child was started")
  }

  fn typed(&self) -> ActorRef<TypedChildMsg> {
    self.typed.lock().unwrap().clone().expect("the typed child was started")
  }
}

/// The classic child: counts its starts, fails on `fail`, and records
/// `hello` with the number of the incarnation that handled it.
struct ClassicChild {
  shared: Arc<Shared>,
  incarnation: usize,
}

impl Actor for ClassicChild {
  fn pre_start(&mut self, _context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    self.incarnation = self.shared.classic_starts.fetch_add(1, Ordering::SeqCst) + 1;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"fail") => panic_any(TestError::new("classic child fails")),
      | Some(&"hello") => {
        let label = if self.incarnation <= 3 {
          format!("classic:raw@{}", self.incarnation)
        } else {
          String::from("classic:raw@more")
        };
        self.shared.handled(&label);
      },
      | _ => {},
    }
    Ok(())
  }
}

fn classic_child(shared: &Arc<Shared>) -> ClassicProps {
  let shared = Arc::clone(shared);
  ClassicProps::new(move || ClassicChild { shared: Arc::clone(&shared), incarnation: 0 })
}

fn failing_classic_child() -> ClassicProps {
  ClassicProps::new(|| -> ClassicChild { panic_any(TestError::new("classic child fails to start")) })
}

fn typed_child(shared: Arc<Shared>) -> Behavior<TypedChildMsg> {
  Behaviors::try_receive_message(move |message| match message {
    | TypedChildMsg::Hello(label) => {
      shared.handled(label);
      Ok(Behaviors::same())
    },
    | TypedChildMsg::Throw(cause) => panic_any(cause),
    | TypedChildMsg::Fail => Err(ActorError::from(TestError::new("typed child fails"))),
  })
}

fn start_classic(
  context: &mut dyn ActorContext<ParentCmd>,
  shared: &Arc<Shared>,
  props: ClassicProps,
) -> ClassicActorRef {
  shared.classic_starts.store(0, Ordering::SeqCst);
  let child = context.actor_of(props).expect("a running typed actor starts classic children");
  *shared.classic.lock().unwrap() = Some(child.clone());
  child
}

fn watch(context: &mut dyn ActorContext<ParentCmd>, shared: &Arc<Shared>, child: Child) {
  match child {
    | Child::Classic => context.watch(&shared.classic().to_typed::<Infallible>()),
    | Child::Typed => context.watch(&shared.typed()),
  }
}

fn signal_name(shared: &Shared, terminated: &ActorRef<Infallible>, cause: Option<&FailureCause>) -> (Child, String) {
  let classic = shared.classic.lock().unwrap().clone();
  let child = if terminated.classic_ref() == classic { Child::Classic } else { Child::Typed };
  let name = match child {
    | Child::Classic => "classic",
    | Child::Typed => "typed",
  };
  if let (Child::Typed, Some(cause)) = (child, cause) {
    let thrown = shared.thrown.lock().unwrap().clone();
    if let Some(original) = thrown {
      let same = cause.with_ref::<Arc<TestError>, _>(|value| Arc::ptr_eq(value, &original)).unwrap();
      let identity = if same == Some(true) { "original" } else { "replaced" };
      return (child, format!("ChildFailed(typed,{identity})"));
    }
  }
  let kind = if cause.is_some() { "ChildFailed" } else { "Terminated" };
  (child, format!("{kind}({name})"))
}

/// The parent counts its starts in `setup`, which a restart runs again.
fn parent(shared: Arc<Shared>) -> Behavior<ParentCmd> {
  Behaviors::setup(move |_context| {
    shared.adapted_starts.fetch_add(1, Ordering::SeqCst);
    parent_receive(Arc::clone(&shared))
  })
}

fn parent_receive(shared: Arc<Shared>) -> Behavior<ParentCmd> {
  let on_signal = Arc::clone(&shared);
  Behaviors::receive_with_signal(
    move |context, command| {
      match command {
        | ParentCmd::Hello(label) => shared.handled(label),
        | ParentCmd::SpawnClassic => {
          start_classic(context, &shared, classic_child(&shared));
        },
        | ParentCmd::SpawnFailingClassicWatched => {
          start_classic(context, &shared, failing_classic_child());
          watch(context, &shared, Child::Classic);
        },
        | ParentCmd::SpawnTyped { supervised } => {
          let behavior = typed_child(Arc::clone(&shared));
          let behavior =
            if supervised { Behaviors::supervise(behavior).on_failure_any(TypedStrategy::stop()) } else { behavior };
          let child = context.spawn_anonymous(behavior);
          let previous = shared.thrown.lock().unwrap().take();
          drop(previous);
          *shared.typed.lock().unwrap() = Some(child);
        },
        | ParentCmd::Watch(child) => watch(context, &shared, child),
        | ParentCmd::ArmRespawn => shared.respawn.store(true, Ordering::SeqCst),
        | ParentCmd::Stop(Child::Classic) => context.stop(&shared.classic().to_typed::<Infallible>()),
        | ParentCmd::Stop(Child::Typed) => context.stop(&shared.typed()),
      }
      Behaviors::same()
    },
    move |context, signal| {
      let (terminated, cause) = match signal {
        | Signal::Terminated(terminated) => (terminated.actor_ref(), None),
        | Signal::ChildFailed(child_failed) => (child_failed.actor_ref(), Some(child_failed.cause())),
        | _ => return Behaviors::unhandled(),
      };
      let (child, name) = signal_name(&on_signal, terminated, cause);
      on_signal.signals.lock().unwrap().push(name);
      if matches!(child, Child::Classic) && on_signal.respawn.load(Ordering::SeqCst) {
        // Re-enters the context from inside the signal.
        start_classic(context, &on_signal, classic_child(&on_signal));
        watch(context, &on_signal, Child::Classic);
      }
      Behaviors::same()
    },
  )
}

/// A classic actor that fails when it is told `fail`.
struct Sibling;

impl Actor for Sibling {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::from(TestError::new("sibling fails")));
    }
    Ok(())
  }
}

/// Starts the typed parent through the adapter next to a classic sibling and
/// restarts both when either fails: a typed actor started through the
/// adapter stops on a failure of its own, so the kernel restarts it only
/// under an all-for-one strategy.
struct Grandparent {
  shared: Arc<Shared>,
  parent: Arc<Mutex<Option<ActorRef<ParentCmd>>>>,
  sibling: Arc<Mutex<Option<ClassicActorRef>>>,
}

impl Actor for Grandparent {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    let parent_ref = context.spawn_anonymous(parent(Arc::clone(&self.shared)), &Props::empty());
    *self.parent.lock().unwrap() = Some(parent_ref);
    *self.sibling.lock().unwrap() = Some(context.actor_of_anonymous(ClassicProps::new(|| Sibling)));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded)
  }
}

struct Harness {
  spec: FraktorSpec,
  shared: Arc<Shared>,
  parent: ActorRef<ParentCmd>,
  sibling: ClassicActorRef,
}

impl Harness {
  fn new() -> Self {
    let mut spec = FraktorSpec::new("TypedClassicAdapterMbt");
    let shared = Arc::new(Shared::default());
    let parent_slot = Arc::new(Mutex::new(None));
    let sibling_slot = Arc::new(Mutex::new(None));
    let props = {
      let shared = Arc::clone(&shared);
      let parent = Arc::clone(&parent_slot);
      let sibling = Arc::clone(&sibling_slot);
      ClassicProps::new(move || Grandparent {
        shared: Arc::clone(&shared),
        parent: Arc::clone(&parent),
        sibling: Arc::clone(&sibling),
      })
    };
    spec.system_mut().actor_of(props);
    spec.system_mut().run_until_idle();
    let parent = parent_slot.lock().unwrap().clone().expect("the grandparent started the typed parent");
    let sibling = sibling_slot.lock().unwrap().clone().expect("the grandparent started the sibling");
    let mut harness = Self { spec, shared, parent, sibling };
    harness.drive();
    harness
  }

  fn drive(&mut self) {
    self.spec.system_mut().run_until_idle();
  }

  fn parent_classic(&self) -> ClassicActorRef {
    self.parent.to_classic().expect("the parent runs in a kernel system")
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "tellAdapted(true)" => self.parent_classic().to_typed::<ParentCmd>().tell(ParentCmd::Hello("adapted:raw")),
      | "tellAdapted(false)" => self.parent.tell(ParentCmd::Hello("adapted:carried")),
      | "tellThroughDroppedRef" => {
        let reference = self.parent_classic().to_typed::<ParentCmd>();
        reference.tell(ParentCmd::Hello("adapted:dropped"));
        drop(reference);
      },
      | "spawnClassic" => self.parent.tell(ParentCmd::SpawnClassic),
      | "spawnFailingClassicWatched" => self.parent.tell(ParentCmd::SpawnFailingClassicWatched),
      | "spawnTyped" => self.parent.tell(ParentCmd::SpawnTyped { supervised: false }),
      | "spawnSupervisedTyped" => self.parent.tell(ParentCmd::SpawnTyped { supervised: true }),
      | "throwTypedCause" => {
        let cause = Arc::new(TestError::new("boom"));
        let previous = self.shared.thrown.lock().unwrap().replace(Arc::clone(&cause));
        drop(previous);
        self.shared.typed().tell(TypedChildMsg::Throw(cause));
      },
      | "watch(Classic)" => self.parent.tell(ParentCmd::Watch(Child::Classic)),
      | "watch(Typed)" => self.parent.tell(ParentCmd::Watch(Child::Typed)),
      | "armRespawn" => self.parent.tell(ParentCmd::ArmRespawn),
      | "tellClassic" => self.shared.classic().to_typed::<&'static str>().tell("hello"),
      | "tellTyped(false)" => self.shared.typed().tell(TypedChildMsg::Hello("typed:carried")),
      | "tellTyped(true)" => {
        let classic = self.shared.typed().to_classic().expect("the typed child runs in a kernel system");
        classic.to_typed::<TypedChildMsg>().tell(TypedChildMsg::Hello("typed:raw"));
      },
      | "failTypedChild(true)" => {
        let classic = self.shared.typed().to_classic().expect("the typed child runs in a kernel system");
        classic.to_typed::<u32>().tell(0);
      },
      | "failTypedChild(false)" => self.shared.typed().tell(TypedChildMsg::Fail),
      | "failClassicThenTell" => {
        let classic = self.shared.classic().to_typed::<&'static str>();
        classic.tell("fail");
        classic.tell("hello");
      },
      | "stopClassic" => self.parent.tell(ParentCmd::Stop(Child::Classic)),
      | "stopTyped" => self.parent.tell(ParentCmd::Stop(Child::Typed)),
      // The parent's sibling fails, and the all-for-one strategy of their
      // classic parent restarts the parent too.
      | "restartAdapted" => self.sibling.tell("fail", self.sibling.no_sender()),
      | other => panic!("unknown action: {other}"),
    }
    self.drive();
  }

  fn status(reference: Option<ClassicActorRef>) -> String {
    match reference {
      | None => "absent".to_owned(),
      | Some(reference) if reference.is_terminated() => "stopped".to_owned(),
      | Some(_) => "running".to_owned(),
    }
  }

  fn observe(&self) -> Snapshot {
    let classic = self.shared.classic.lock().unwrap().clone();
    let typed = self.shared.typed.lock().unwrap().clone().and_then(|typed| typed.to_classic());
    Snapshot {
      classic_status: Self::status(classic),
      classic_starts: self.shared.classic_starts.load(Ordering::SeqCst),
      adapted_starts: self.shared.adapted_starts.load(Ordering::SeqCst),
      typed_status: Self::status(typed),
      signals: self.shared.signals.lock().unwrap().clone(),
      handled: self.shared.handled.lock().unwrap().clone(),
    }
  }

  fn finish(mut self) {
    self.spec.terminate();
  }
}

/// Where a replay left the run: the run, the step, its action, and the
/// states expected and observed.
type Divergence = Box<(String, usize, String, Snapshot, Snapshot)>;

fn replay(json: &str) -> Result<(), Divergence> {
  replay_traces(serde_json::from_str(json).expect("valid trace json"))
}

fn replay_traces(traces: BTreeMap<String, Vec<Frame>>) -> Result<(), Divergence> {
  for (name, frames) in traces {
    let mut harness = Harness::new();
    for (index, frame) in frames.into_iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      let expected = Snapshot {
        classic_status: frame.classic_status,
        classic_starts: frame.classic_starts,
        adapted_starts: frame.adapted_starts,
        typed_status: frame.typed_status,
        signals: frame.signals,
        handled: frame.handled,
      };
      if actual != expected {
        harness.finish();
        return Err(Box::new((name, index, frame.action, expected, actual)));
      }
    }
    harness.finish();
  }
  Ok(())
}

#[test]
fn typed_classic_adapter_replays_the_runs() {
  let json = include_str!("typed_classic_adapter_traces.json");
  if let Err(divergence) = replay(json) {
    let (run, step, action, expected, actual) = *divergence;
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn typed_classic_adapter_rejects_replacing_typed_cause() {
  let json = include_str!("typed_classic_adapter_replaces_typed_cause_traces.json");
  let mut traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  for name in ["watchTypedCauseTest", "watchSupervisedTypedCauseTest"] {
    let frames = traces.remove(name).expect("missing cause trace");
    let divergence = replay_traces(BTreeMap::from([(name.to_owned(), frames)])).expect_err("cause must diverge");
    let (run, step, action, mut expected, actual) = *divergence;
    assert_eq!(run, name);
    assert_eq!(step, 3);
    assert_eq!(action, "throwTypedCause");
    assert_eq!(expected.signals, ["ChildFailed(typed,replaced)"]);
    assert_eq!(actual.signals, ["ChildFailed(typed,original)"]);
    expected.signals.clone_from(&actual.signals);
    assert_eq!(actual, expected);
  }
}

#[test]
fn typed_classic_adapter_rejects_stopping_classic_children() {
  let json = include_str!("typed_classic_adapter_stops_classic_children_traces.json");
  let divergence = replay(json).expect_err("stops_classic_children mutant must diverge from the adapter");
  assert_eq!(divergence.2, "failClassicThenTell");
}

#[test]
fn typed_classic_adapter_rejects_refusing_raw_messages() {
  let json = include_str!("typed_classic_adapter_rejects_raw_traces.json");
  let divergence = replay(json).expect_err("rejects_raw mutant must diverge from the adapter");
  assert_eq!(divergence.2, "tellAdapted(true)");
}

#[test]
fn typed_classic_adapter_rejects_cancelling_on_drop() {
  let json = include_str!("typed_classic_adapter_drop_cancels_message_traces.json");
  let divergence = replay(json).expect_err("drop_cancels_message mutant must diverge from the adapter");
  assert_eq!(divergence.2, "tellThroughDroppedRef");
}

#[test]
fn typed_classic_adapter_rejects_unwatching_after_signal() {
  let json = include_str!("typed_classic_adapter_unwatches_after_signal_traces.json");
  let divergence = replay(json).expect_err("unwatches_after_signal mutant must diverge from the adapter");
  assert_eq!(
    (divergence.0.as_str(), divergence.1, divergence.2.as_str()),
    ("respawnsInsideTerminatedSignalTest", 6, "stopClassic")
  );
}

#[test]
fn typed_classic_adapter_rejects_forgetting_typed_children_on_restart() {
  let json = include_str!("typed_classic_adapter_forgets_typed_children_on_restart_traces.json");
  let divergence = replay(json).expect_err("forgets_typed_children_on_restart mutant must diverge from the adapter");
  assert_eq!(divergence.2, "failTypedChild(false)");
}

#[test]
fn typed_classic_adapter_rejects_refusing_typed_raw_messages() {
  let json = include_str!("typed_classic_adapter_rejects_typed_raw_traces.json");
  let divergence = replay(json).expect_err("rejects_typed_raw mutant must diverge from the adapter");
  assert_eq!(divergence.2, "tellTyped(true)");
}
