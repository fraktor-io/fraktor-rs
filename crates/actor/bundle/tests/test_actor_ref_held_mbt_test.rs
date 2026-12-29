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

//! Replays the traces of `../../actor-testkit/bundle/specs/interface/test_actor_ref_held_contract.qnt` against a real
//! `TestActorRef`.
//!
//! The model says what Pekko's `underlyingActor` returns while a failure in
//! the supervision chain above the read actor waits for a decision, and how
//! a read of the running actor follows its mailbox. The driver builds the
//! chain `root -> a -> b -> c`, with `c` a `TestActorRef`, performs each
//! model action on it and reads back the decision count, `c`'s current
//! instance and the last read:
//!
//! - `init`, `initFatalB`: the chain, in the second with `b` marked failed
//!   fatally before `c` starts: `b`'s restart fails in `post_restart` and a
//!   second restart succeeds;
//! - `raise`: `a`, `b` or `c` fails on a message, and the failure waits;
//! - `sendUser`: a message is queued at `c`;
//! - `read`: `TestActorRef::underlying_snapshot`, caught when it panics;
//! - `decide`: the waiting failure's parent decides and the system settles,
//!   except that a restart of `c` whose `post_restart` fails stops at the
//!   second failure, before its decision.
//!
//! The traces sit in `tests/fixtures/test_actor_ref_held/<seed>.json`, one
//! file per seed whose `#meta` names the model run they come from, so the
//! test needs no quint. After a change to the model,
//! `python3 scripts/test_actor_ref_held_fixtures.py` writes them again from
//! the model with the pinned quint, and its `--check` fails while one is
//! stale.

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use serde::Deserialize;

use core::result;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Result<T = ()> = result::Result<T, String>;

const SPEC_SYSTEM_NAME: &str = "TestActorRefHeldMbt";

const RESTART: u8 = 0;
const STOP: u8 = 1;

/// What every actor of one trace shares with the driver.
#[derive(Default)]
struct Shared {
  decisions: AtomicUsize,
  directive: AtomicU8,
  generations: AtomicI64,
  fatal_armed: AtomicBool,
  fatal_fired: AtomicBool,
  b_fatal_armed: AtomicBool,
  current: Mutex<Snap>,
  a: Mutex<Option<ActorRef>>,
  b: Mutex<Option<ActorRef>>,
}

impl Shared {
  /// Answers the directive the driver set for this decision, and counts it.
  fn strategy(self: &Arc<Self>) -> SupervisorStrategy {
    let shared = Arc::clone(self);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        shared.decisions.fetch_add(1, Ordering::Relaxed);
        if shared.directive.load(Ordering::Relaxed) == STOP {
          Directive::Stop
        } else {
          Directive::Restart
        }
      })
      .with_logging_enabled(false)
  }
}

struct Fail;

struct UserMsg;

/// The instance of `c` a read sees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Snap {
  gen: i64,
  failures: i64,
  count: i64,
}

/// `root`, `a` and `b`: each starts its next actor when it has one, fails on
/// [`Fail`], and decides on its child's failures through [`Shared`]. The
/// first `post_restart` of `b` after the driver arms it fails, which marks
/// `b` failed fatally.
struct Node {
  shared: Arc<Shared>,
  next: Option<&'static str>,
}

impl Actor for Node {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let Some(name) = self.next else {
      return Ok(());
    };
    let shared = Arc::clone(&self.shared);
    let next = if name == "a" { Some("b") } else { None };
    let child = context
      .actor_of(Props::new(move || Node { shared: Arc::clone(&shared), next }), name)
      .expect("the next node starts");
    let slot = if name == "a" { &self.shared.a } else { &self.shared.b };
    *slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    assert!(!message.is::<Fail>(), "held decision");
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> result::Result<(), ActorError> {
    assert!(
      self.next.is_some() || !self.shared.b_fatal_armed.swap(false, Ordering::Relaxed),
      "post_restart of b fails once"
    );
    self.pre_start(context)?;
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.shared.strategy()
  }
}

/// `c`, the read actor. Its first `post_restart` after the driver arms it
/// fails, which keeps the fresh instance and marks `c` failed fatally.
struct Target {
  shared: Arc<Shared>,
  snap: Snap,
}

impl Target {
  fn publish(&self) {
    *self.shared.current.lock().unwrap() = self.snap;
  }
}

struct IdleGrandchild;

impl Actor for IdleGrandchild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

impl Actor for Target {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    // A plain hand-driven grandchild defers `finishRecreate` until its own
    // termination turn, so a failing `post_restart` on CallingThread `c` runs
    // outside `b`'s system-message drain and leaves `b`'s second decision pending.
    let _ = context.actor_of(Props::new(|| IdleGrandchild), "grandchild").expect("grandchild starts");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<UserMsg>() {
      self.snap.count += 1;
      self.publish();
    } else if message.is::<Fail>() {
      self.snap.failures += 1;
      self.publish();
      panic!("held decision");
    };
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> result::Result<(), ActorError> {
    if self.shared.fatal_armed.swap(false, Ordering::Relaxed) {
      self.shared.fatal_fired.store(true, Ordering::Relaxed);
      panic!("post_restart fails once");
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.snap))
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ReadView {
  kind: String,
  gen: i64,
  failures: i64,
  count: i64,
}

impl ReadView {
  fn none() -> Self {
    Self { kind: String::from("none"), gen: 0, failures: 0, count: 0 }
  }
}

struct World {
  spec: FraktorSpec,
  shared: Arc<Shared>,
  step_boundary: ActorRef,
  c: TestActorRef,
  pending: Option<String>,
  last_read: ReadView,
}

impl World {
  /// Builds the chain; with `fatal_b`, `b` is marked failed fatally
  /// before `c` starts, so that `b`'s first restart, whose default
  /// `pre_restart` stops the children, has none to stop.
  fn new(fatal_b: bool) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let shared = Arc::new(Shared::default());
    let root_shared = Arc::clone(&shared);
    spec.system_mut().actor_of(Props::new(move || Node { shared: Arc::clone(&root_shared), next: Some("a") }));
    let step_boundary =
      spec.system_mut().actor_of(Props::new(|| Node { shared: Arc::new(Shared::default()), next: None }));
    spec.system_mut().run_until_idle();
    let b = shared.b.lock().unwrap().clone().expect("b is published");
    if fatal_b {
      shared.directive.store(RESTART, Ordering::Relaxed);
      shared.b_fatal_armed.store(true, Ordering::Relaxed);
      b.tell(Fail, spec.system().dead_letters());
      spec.system_mut().run_until_idle();
      assert!(!shared.b_fatal_armed.load(Ordering::Relaxed), "the restart of b ran its post_restart");
      assert_eq!(shared.decisions.load(Ordering::Relaxed), 2, "a decided on b's failure and on its failed restart");
      shared.decisions.store(0, Ordering::Relaxed);
    }
    let target_shared = Arc::clone(&shared);
    let props = Props::new(move || {
      let gen = target_shared.generations.fetch_add(1, Ordering::Relaxed) + 1;
      let target = Target { shared: Arc::clone(&target_shared), snap: Snap { gen, failures: 0, count: 0 } };
      target.publish();
      target
    });
    let c = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &b);
    spec.system_mut().run_until_idle();
    Self { spec, shared, step_boundary, c, pending: None, last_read: ReadView::none() }
  }

  fn decisions(&self) -> usize {
    self.shared.decisions.load(Ordering::Relaxed)
  }

  fn raise(&mut self, who: &str, fatal_restart: bool) -> Result {
    let sender = self.spec.system().dead_letters();
    self.shared.fatal_armed.store(who == "c" && fatal_restart, Ordering::Relaxed);
    match who {
      | "c" => self.c.tell(Fail, sender),
      | "a" | "b" => {
        let slot = if who == "a" { &self.shared.a } else { &self.shared.b };
        let node = slot.lock().unwrap().clone().ok_or_else(|| format!("{who} is not published"))?;
        node.tell(Fail, sender);
        if !self.spec.system_mut().run_one() {
          return Err(format!("{who} did not take its failing message"));
        }
      },
      | _ => return Err(format!("unknown actor `{who}`")),
    }
    self.pending = Some(who.to_string());
    Ok(())
  }

  fn read(&mut self) -> Result {
    let c = &self.c;
    let read = panic::catch_unwind(AssertUnwindSafe(|| c.underlying_snapshot::<Snap>()));
    self.last_read = match read {
      | Ok(snap) => ReadView { kind: String::from("value"), gen: snap.gen, failures: snap.failures, count: snap.count },
      | Err(payload) => {
        let message = payload
          .downcast_ref::<String>()
          .cloned()
          .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
          .unwrap_or_default();
        if !message.contains("underlying actor is terminated") {
          return Err(format!("the read panicked: {message}"));
        }
        ReadView { kind: String::from("terminated"), gen: 0, failures: 0, count: 0 }
      },
    };
    Ok(())
  }

  /// Runs the system up to the idle actor's message: `run_one` skips
  /// system-only turns, so it stops after the work queued before it.
  fn step(&mut self) -> Result {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    if !self.spec.system_mut().run_one() {
      return Err(String::from("the idle actor did not take the step message"));
    }
    Ok(())
  }

  fn decide(&mut self, directive: &str) -> Result {
    let pending = self.pending.take().ok_or_else(|| String::from("decide without a pending failure"))?;
    let restart = match directive {
      | "Restart" => true,
      | "Stop" => false,
      | _ => return Err(format!("unknown directive `{directive}`")),
    };
    self.shared.directive.store(if restart { RESTART } else { STOP }, Ordering::Relaxed);
    let before = self.decisions();
    if pending == "c" && restart && self.shared.fatal_armed.load(Ordering::Relaxed) {
      self.shared.fatal_fired.store(false, Ordering::Relaxed);
      for _ in 0..4 {
        if self.shared.fatal_fired.load(Ordering::Relaxed) {
          break;
        }
        self.step()?;
      }
      if !self.shared.fatal_fired.load(Ordering::Relaxed) || self.decisions() != before + 1 {
        return Err(String::from("the restart of c did not stop at its failed post_restart"));
      }
      self.pending = Some(pending);
    } else {
      self.spec.system_mut().run_until_idle();
      if self.decisions() != before + 1 {
        return Err(format!("expected one decision on {pending}, saw {}", self.decisions() - before));
      }
    }
    Ok(())
  }
}

/// The variables of the model the replay compares after every step.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  c_alive: bool,
  c_gen: i64,
  c_failures: i64,
  c_count: i64,
  decisions: i64,
  last_read: ReadView,
}

impl World {
  fn observe(&self) -> Observed {
    let current = *self.shared.current.lock().unwrap();
    Observed {
      c_alive: !self.c.is_terminated(),
      c_gen: current.gen,
      c_failures: current.failures,
      c_count: current.count,
      decisions: i64::try_from(self.decisions()).expect("the decision count fits an i64"),
      last_read: self.last_read.clone(),
    }
  }
}

#[derive(Deserialize)]
struct Fixture {
  traces: Vec<Trace>,
}

#[derive(Deserialize)]
struct Trace {
  states: Vec<FixtureState>,
}

/// One state of a fixture trace: the action that led to it, the picks it
/// made, and the state the model reached.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureState {
  #[serde(rename = "mbt::actionTaken")]
  action: String,
  #[serde(rename = "mbt::nondetPicks", default)]
  picks: Picks,
  c_alive: bool,
  c_gen: i64,
  c_failures: i64,
  c_count: i64,
  decisions: i64,
  last_read: ReadView,
}

impl FixtureState {
  fn expected(&self) -> Observed {
    Observed {
      c_alive: self.c_alive,
      c_gen: self.c_gen,
      c_failures: self.c_failures,
      c_count: self.c_count,
      decisions: self.decisions,
      last_read: self.last_read.clone(),
    }
  }
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Picks {
  who: Option<String>,
  fatal_restart: Option<bool>,
  directive: Option<String>,
}

fn apply(world: &mut Option<World>, state: &FixtureState) -> Result {
  if state.action == "init" || state.action == "initFatalB" {
    *world = Some(World::new(state.action == "initFatalB"));
    return Ok(());
  }
  let world = world.as_mut().ok_or_else(|| String::from("a step before init"))?;
  let picks = &state.picks;
  match state.action.as_str() {
    | "raise" => match (&picks.who, picks.fatal_restart) {
      | (Some(who), Some(fatal_restart)) => world.raise(&who.to_lowercase(), fatal_restart),
      | _ => Err(String::from("raise without its who and fatalRestart picks")),
    },
    | "sendUser" => {
      world.c.tell(UserMsg, world.spec.system().dead_letters());
      Ok(())
    },
    | "read" => world.read(),
    | "decide" => {
      world.decide(picks.directive.as_deref().ok_or_else(|| String::from("decide without its directive pick"))?)
    },
    | action => Err(format!("unexpected test_actor_ref_held action `{action}`")),
  }
}

/// Replays every trace of one fixture and returns the first step whose
/// action fails or whose state differs from the model's, or `None` when the
/// port follows every step.
fn divergence(seed: &str, json: &str) -> Option<String> {
  let fixture: Fixture =
    itf::from_str(json).unwrap_or_else(|error| panic!("seed {seed}: the fixture decodes: {error}"));
  assert!(!fixture.traces.is_empty(), "seed {seed}: the fixture holds traces");
  for (trace, Trace { states }) in fixture.traces.iter().enumerate().map(|(index, trace)| (index + 1, trace)) {
    assert!(
      matches!(states.first().map(|state| state.action.as_str()), Some("init" | "initFatalB")),
      "seed {seed}, trace {trace} starts at an initial action"
    );
    let mut world = None;
    let found = states.iter().enumerate().find_map(|(step, state)| {
      let at = format!("seed {seed}, trace {trace}, step {step} ({})", state.action);
      if let Err(error) = apply(&mut world, state) {
        return Some(format!("{at}: {error}"));
      }
      let observed = world.as_ref().map(World::observe);
      let expected = Some(state.expected());
      (observed != expected)
        .then(|| format!("{at}: the model and the port diverge: {observed:?}, the model {expected:?}"))
    });
    if let Some(mut last) = world.take() {
      last.spec.terminate();
    }
    if found.is_some() {
      return found;
    }
  }
  None
}

fn replay(seed: &str, json: &str) {
  if let Some(divergence) = divergence(seed, json) {
    panic!("{divergence}");
  }
}

#[test]
fn replays_the_model_traces_of_seed_0xa1737() {
  replay("0xa1737", include_str!("fixtures/test_actor_ref_held/0xa1737.json"));
}

#[test]
fn replays_the_model_traces_of_seed_0x1737() {
  replay("0x1737", include_str!("fixtures/test_actor_ref_held/0x1737.json"));
}

#[test]
fn replays_the_model_traces_of_seed_0x17370() {
  replay("0x17370", include_str!("fixtures/test_actor_ref_held/0x17370.json"));
}

#[test]
fn replays_the_model_traces_of_seed_0x5eed1737() {
  replay("0x5eed1737", include_str!("fixtures/test_actor_ref_held/0x5eed1737.json"));
}

#[test]
fn replays_the_model_traces_of_seed_0x1737_from_a_fatally_marked_b() {
  replay("0x1737 (initFatalB)", include_str!("fixtures/test_actor_ref_held/0x1737-fatal-b.json"));
}

// Negative controls (#859): each fixture holds traces of a copy of the model
// whose `read` is one of the bugs the model names, written by
// scripts/test_actor_ref_held_fixtures.py. The real `TestActorRef` departs
// from each at a read.
#[test]
fn departs_from_the_traces_of_each_read_bug() {
  for (bug, expected_action, json) in [
    (
      "probe_drives_every_decision",
      "(read)",
      include_str!("fixtures/test_actor_ref_held/mutant-probe_drives_every_decision.json"),
    ),
    ("own_failure_only", "(read)", include_str!("fixtures/test_actor_ref_held/mutant-own_failure_only.json")),
    ("parent_only", "(read)", include_str!("fixtures/test_actor_ref_held/mutant-parent_only.json")),
    (
      "ancestor_perpetrator_only",
      "(read)",
      include_str!("fixtures/test_actor_ref_held/mutant-ancestor_perpetrator_only.json"),
    ),
    (
      "send_user_queues_while_running",
      "(sendUser)",
      include_str!("fixtures/test_actor_ref_held/mutant-send_user_queues_while_running.json"),
    ),
  ] {
    let divergence = divergence(&format!("0x1737 ({bug})"), json);
    let expected = format!("{expected_action}: the model and the port diverge");
    assert!(divergence.as_deref().is_some_and(|text| text.contains(&expected)), "{bug}: {divergence:?}");
  }
}
