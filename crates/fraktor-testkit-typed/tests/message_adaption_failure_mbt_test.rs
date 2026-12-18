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

//! MBT replay of `crates/fraktor-actor-typed/specs/message_adaption_failure.qnt`
//! (#2316) against `MessageAdaptionFailure` in `fraktor-actor-typed`.
//!
//! A typed child is started by a classic parent through
//! `ClassicActorContextOps` (anonymous or named), whose decider records that
//! it was consulted and answers `Restart`, or by a typed parent that watches
//! it and records a `ChildFailed`. The child registers a message adapter that
//! panics on `0`; the test tells it through that adapter and through a
//! `to_typed` reference of another type, drives the system to rest after each
//! action, and compares what it observes with the run's state.
//! `failThenTell` queues both inputs before driving the system. With a
//! reentering handler, the replay checks that the second input's adapted
//! message is handled before the message the signal handler sends to itself.

use std::collections::BTreeMap;
use std::panic::panic_any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_actor_typed::adapter::{
  classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
  typed::TypedActorRefOps,
};
use fraktor_actor_typed::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::TestException;
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  status: String,
  starts: usize,
  consulted: bool,
  handled: Vec<String>,
  signals: Vec<String>,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  status: String,
  starts: usize,
  consulted: bool,
  handled: Vec<String>,
  signals: Vec<String>,
}

#[derive(Clone, Copy, Debug)]
enum Origin {
  Anonymous,
  Named,
  FromTyped,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
  Default,
  Handles,
  Reenters,
}

#[derive(Clone, Copy, Debug)]
enum ChildMsg {
  Adapted,
  Reentered,
}

#[derive(Default)]
struct Shared {
  child: Mutex<Option<ActorRef<ChildMsg>>>,
  adapter: Mutex<Option<ActorRef<u32>>>,
  starts: AtomicUsize,
  consulted: AtomicBool,
  handled: Mutex<Vec<String>>,
  signals: Mutex<Vec<String>>,
}

impl Shared {
  fn adapter(&self) -> ActorRef<u32> {
    self.adapter.lock().unwrap().clone().expect("the child registered its adapter")
  }

  fn child(&self) -> ActorRef<ChildMsg> {
    self.child.lock().unwrap().clone().expect("the child was started")
  }
}

/// The child: counts its starts, adapts `0` by panicking and any other
/// number to `Adapted`, and treats `MessageAdaptionFailure` as `mode` says.
fn child(shared: Arc<Shared>, mode: Mode) -> Behavior<ChildMsg> {
  Behaviors::setup(move |context| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    let adapter = context.message_adapter(|n: u32| {
      if n == 0 {
        panic_any(TestException::new("adapt fails"));
      }
      ChildMsg::Adapted
    });
    *shared.adapter.lock().unwrap() = Some(adapter);
    let on_message = Arc::clone(&shared);
    let on_signal = Arc::clone(&shared);
    Behaviors::receive_with_signal(
      move |_context, message| {
        let label = match message {
          | ChildMsg::Adapted => "adapted",
          | ChildMsg::Reentered => "reentered",
        };
        on_message.handled.lock().unwrap().push(label.to_owned());
        Behaviors::same()
      },
      move |context, signal| {
        let Signal::MessageAdaptionFailure(failure) = signal else {
          return Behaviors::unhandled();
        };
        let kind = if failure.exception().is::<TestException>() { "adapter" } else { "wrong-type" };
        on_signal.signals.lock().unwrap().push(format!("MessageAdaptionFailure({kind})"));
        match mode {
          | Mode::Default => Behaviors::unhandled(),
          | Mode::Handles => Behaviors::same(),
          | Mode::Reenters => {
            context.self_ref().tell(ChildMsg::Reentered);
            Behaviors::same()
          },
        }
      },
    )
  })
}

#[derive(Clone, Copy, Debug)]
struct Spawn {
  named: bool,
  mode: Mode,
}

/// A classic parent that starts the child through the adapter, records that
/// its decider was consulted, and answers `Restart`, the classic default.
struct ClassicParent {
  shared: Arc<Shared>,
}

impl Actor for ClassicParent {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<Spawn>() {
      let behavior = child(Arc::clone(&self.shared), spawn.mode);
      let reference = if spawn.named {
        context.spawn(behavior, "child", &Props::empty()).expect("the name is free")
      } else {
        context.spawn_anonymous(behavior, &Props::empty())
      };
      *self.shared.child.lock().unwrap() = Some(reference);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::default_strategy().with_decider(move |_child: &ClassicActorRef, _cause| {
      shared.consulted.store(true, Ordering::SeqCst);
      Directive::Restart
    })
  }
}

/// A typed parent that starts the child with its typed context and watches
/// it; a `ChildFailed` is the parent's strategy deciding the child's failure.
fn typed_parent(shared: Arc<Shared>, mode: Mode) -> Behavior<()> {
  let on_signal = Arc::clone(&shared);
  Behaviors::receive_with_signal(
    move |context, ()| {
      let reference = context.spawn_anonymous(child(Arc::clone(&shared), mode));
      context.watch(&reference);
      *shared.child.lock().unwrap() = Some(reference);
      Behaviors::same()
    },
    move |_context, signal| {
      if matches!(signal, Signal::ChildFailed(_)) {
        on_signal.consulted.store(true, Ordering::SeqCst);
        return Behaviors::same();
      }
      Behaviors::unhandled()
    },
  )
}

fn parse_spawn(action: &str) -> Option<(Origin, Mode)> {
  let arguments = action.strip_prefix("spawn(")?.strip_suffix(')')?;
  let (origin, mode) = arguments.split_once(", ")?;
  let origin = match origin {
    | "Anonymous" => Origin::Anonymous,
    | "Named" => Origin::Named,
    | "FromTyped" => Origin::FromTyped,
    | other => panic!("unknown origin: {other}"),
  };
  let mode = match mode {
    | "Default" => Mode::Default,
    | "Handles" => Mode::Handles,
    | "Reenters" => Mode::Reenters,
    | other => panic!("unknown mode: {other}"),
  };
  Some((origin, mode))
}

struct Harness {
  spec: FraktorSpec,
  shared: Arc<Shared>,
}

impl Harness {
  fn new() -> Self {
    Self { spec: FraktorSpec::new("MessageAdaptionFailureMbt"), shared: Arc::new(Shared::default()) }
  }

  fn spawn(&mut self, origin: Origin, mode: Mode) {
    match origin {
      | Origin::Anonymous | Origin::Named => {
        let shared = Arc::clone(&self.shared);
        let parent =
          self.spec.system_mut().actor_of(ClassicProps::new(move || ClassicParent { shared: Arc::clone(&shared) }));
        parent.tell(Spawn { named: matches!(origin, Origin::Named), mode }, parent.no_sender());
      },
      | Origin::FromTyped => {
        let parent =
          self.spec.system_mut().spawn_anonymous(typed_parent(Arc::clone(&self.shared), mode), &Props::empty());
        parent.tell(());
      },
    }
  }

  fn step(&mut self, action: &str) {
    if let Some((origin, mode)) = parse_spawn(action) {
      self.spawn(origin, mode);
    } else {
      match action {
        | "init" => {},
        | "tellAdapted" => self.shared.adapter().tell(1),
        | "failAdapting(AdapterFails)" => self.shared.adapter().tell(0),
        | "failAdapting(WrongType)" => {
          let classic = self.shared.child().to_classic().expect("the child runs in a kernel system");
          classic.to_typed::<u32>().tell(7);
        },
        | "failThenTell" => {
          let adapter = self.shared.adapter();
          adapter.tell(0);
          adapter.tell(1);
        },
        | "failThroughDroppedRef" => {
          let adapter = self.shared.adapter();
          adapter.tell(0);
          drop(adapter);
        },
        | other => panic!("unknown action: {other}"),
      }
    }
    self.spec.system_mut().run_until_idle();
  }

  fn observe(&self) -> Snapshot {
    let child = self.shared.child.lock().unwrap().clone().and_then(|child| child.to_classic());
    let status = match child {
      | None => "absent",
      | Some(child) if child.is_terminated() => "stopped",
      | Some(_) => "running",
    };
    Snapshot {
      status: status.to_owned(),
      starts: self.shared.starts.load(Ordering::SeqCst),
      consulted: self.shared.consulted.load(Ordering::SeqCst),
      handled: self.shared.handled.lock().unwrap().clone(),
      signals: self.shared.signals.lock().unwrap().clone(),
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
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  for (name, frames) in traces {
    let mut harness = Harness::new();
    for (index, frame) in frames.into_iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      let expected = Snapshot {
        status: frame.status,
        starts: frame.starts,
        consulted: frame.consulted,
        handled: frame.handled,
        signals: frame.signals,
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
fn message_adaption_failure_replays_the_runs() {
  let json = include_str!("message_adaption_failure_traces.json");
  if let Err(divergence) = replay(json) {
    let (run, step, action, expected, actual) = *divergence;
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn message_adaption_failure_rejects_a_named_child_failing_to_its_parent() {
  let json = include_str!("message_adaption_failure_named_fails_to_parent_traces.json");
  let divergence = replay(json).expect_err("named_fails_to_parent mutant must diverge from the adapter");
  assert_eq!(divergence.2, "failAdapting(AdapterFails)");
}

#[test]
fn message_adaption_failure_rejects_a_failure_that_skips_the_behavior() {
  let json = include_str!("message_adaption_failure_failure_skips_behavior_traces.json");
  let divergence = replay(json).expect_err("failure_skips_behavior mutant must diverge from the adapter");
  assert_eq!(divergence.2, "failThroughDroppedRef");
}

#[test]
fn message_adaption_failure_rejects_handling_a_message_behind_a_stop() {
  let json = include_str!("message_adaption_failure_handles_behind_stopped_traces.json");
  let divergence = replay(json).expect_err("handles_behind_stopped mutant must diverge from the adapter");
  assert_eq!(divergence.2, "failThenTell");
}
