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

//! Replays `hot_swap_contract.qnt` on a real actor.

// Replays the runs of `../kernel/specs/interface/hot_swap_contract.qnt` (#1539) from the fixture
// `hot_swap_traces.json` (written by scripts/quint_run_fixtures.py) on a real
// actor under the user guardian.
//
// The actor's behaviours are numbered as in the spec: its initial `receive` is
// 0, and the frames it installs are 1 to 4. Every behaviour handles a `Turn`
// the same way: it records its own number, makes the turn's `become` and
// `unbecome` calls, and then returns, or panics to be restarted or resumed.
// The guardian's decider reads the panic: "resume" resumes, anything else
// restarts.
//
// A delivery in the spec is several steps (`beginReceiveWith`, the calls, and
// how it ends), so the replay gathers a turn's calls and sends one `Turn` at
// the step that ends it (`finishReceive`, `failAndRestartWith`,
// `failAndResume`, or the end of the run). The constructor's `become` calls
// (`ctorBecomeWith`) run in `pre_start`, which the port runs where Pekko runs
// the constructor's code, and again after a restart. The replay reads every
// construction's calls from the run before it starts.
//
// At each step that ends a turn, at `finishConstructWith`, at `stopActor`, and
// at the end of the run, the replay compares the behaviour that handled the
// last message (`lastDispatched`), the number of restarts (`incarnation`), and
// whether the actor has stopped. Every message a step sends must be handled
// exactly once; a message lost or handled twice is its own departure. The
// reachability run takes each branch of `step` through `stepBy`, which the
// replay reads as the action of that branch.
//
// The negative control replays runs of six mutants of the spec, each taking one
// defect's branch on every step: `become(_, discardOld = true)` drops every
// frame below, `become(_, discardOld = false)` replaces the head, finishing the
// constructor puts the initial behaviour above the constructor's `become`, a
// restart keeps the stack, a message goes to the initial behaviour, and a
// resume drops the stack. The actor must reject each at a step it compares.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::mem;
const RESUME: &str = "resume";
const RESTART: &str = "restart";

#[derive(Clone, Copy, Debug)]
enum Call {
  Become { behavior: u8, discard_old: bool },
  Unbecome,
}

#[derive(Clone, Copy)]
enum End {
  Return,
  Panic(&'static str),
}

/// One message: the calls its behaviour makes, and how it ends.
#[derive(Clone)]
struct Turn {
  calls: Vec<Call>,
  end: End,
}

/// What the actor and the replay share.
#[derive(Default)]
struct Shared {
  /// The calls of each construction, in order.
  constructions: Mutex<VecDeque<Vec<Call>>>,
  /// The number of each behaviour that handled a `Turn`, in order.
  dispatched: Mutex<Vec<u8>>,
  /// The instances the recipe built, less one.
  incarnation: AtomicI64,
}

fn make(calls: &[Call], context: &mut ActorContext<'_>, shared: &Arc<Shared>) {
  for call in calls {
    match *call {
      | Call::Become { behavior: number, discard_old: true } => context.change_behavior(behavior(number, shared)),
      | Call::Become { behavior: number, discard_old: false } => context.push_behavior(behavior(number, shared)),
      | Call::Unbecome => context.pop_behavior(),
    }
  }
}

fn handle(number: u8, shared: &Arc<Shared>, context: &mut ActorContext<'_>, message: &Message) {
  let Some(turn) = message.downcast_ref::<Turn>() else {
    return;
  };
  shared.dispatched.lock().unwrap().push(number);
  make(&turn.calls, context, shared);
  if let End::Panic(reason) = turn.end {
    panic!("{reason}");
  }
}

fn behavior(
  number: u8,
  shared: &Arc<Shared>,
) -> impl FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send + 'static {
  let shared = Arc::clone(shared);
  move |context: &mut ActorContext<'_>, message: Message| {
    handle(number, &shared, context, &message);
    Ok(())
  }
}

/// Behaviour 0, whose constructor's calls run in `pre_start`.
struct Swapper(Arc<Shared>);

impl Actor for Swapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let calls = self.0.constructions.lock().unwrap().pop_front().expect("the run constructs the actor this often");
    make(&calls, context, &self.0);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    handle(0, &self.0, context, &message);
    Ok(())
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  phase: String,
  incarnation: i64,
  last_dispatched: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  stopped: bool,
  incarnation: i64,
  last_dispatched: i64,
}

/// The action of a row in the form the other runs use: the reachability run
/// takes each branch of `step` through `stepBy(name, b)`.
fn canonical(action: &str) -> String {
  let Some(arguments) = action.strip_prefix("stepBy(").and_then(|rest| rest.strip_suffix(')')) else {
    return action.to_string();
  };
  let (name, behavior) = arguments.split_once(',').unwrap_or_else(|| panic!("`{action}` names no branch"));
  let behavior = behavior.trim();
  match name.trim().trim_matches('"') {
    | "ctor_become_replace" => format!("ctorBecomeWith(\"none\", {behavior}, true)"),
    | "ctor_become_push" => format!("ctorBecomeWith(\"none\", {behavior}, false)"),
    | "finish_ctor" => "finishConstructWith(\"none\")".to_string(),
    | "begin_receive" => "beginReceiveWith(\"none\")".to_string(),
    | "become_replace" => format!("becomeInReceiveWith(\"none\", {behavior}, true)"),
    | "become_push" => format!("becomeInReceiveWith(\"none\", {behavior}, false)"),
    | "unbecome" => "unbecomeInReceiveWith(\"none\")".to_string(),
    | "finish_receive" => "finishReceive".to_string(),
    | "restart" => "failAndRestartWith(\"none\")".to_string(),
    | "resume" => "failAndResume".to_string(),
    | "stop" => "stopActor".to_string(),
    | other => panic!("`{action}` names the unknown branch `{other}`"),
  }
}

impl Row {
  fn expected(&self) -> Observed {
    Observed { stopped: self.phase == "Stopped", incarnation: self.incarnation, last_dispatched: self.last_dispatched }
  }

  fn name(&self) -> &str {
    self.action.split('(').next().unwrap_or(&self.action)
  }

  /// The call a `ctorBecomeWith` or `becomeInReceiveWith` row makes.
  fn call(&self) -> Call {
    let arguments: Vec<&str> = self
      .action
      .split_once('(')
      .map_or("", |(_, rest)| rest.trim_end_matches(')'))
      .split(',')
      .map(str::trim)
      .collect();
    match (self.name(), arguments.as_slice()) {
      | ("ctorBecomeWith" | "becomeInReceiveWith", [_, behavior, discard_old]) => Call::Become {
        behavior: behavior.parse().unwrap_or_else(|_| panic!("`{}` names no behaviour", self.action)),
        discard_old: *discard_old == "true",
      },
      | ("unbecomeInReceiveWith", _) => Call::Unbecome,
      | _ => panic!("`{}` makes no call", self.action),
    }
  }
}

/// The calls of each construction of the run: the `ctorBecomeWith` rows before
/// each `finishConstructWith`.
fn constructions(rows: &[Row]) -> VecDeque<Vec<Call>> {
  let mut all = VecDeque::new();
  let mut calls = Vec::new();
  for row in rows {
    match row.name() {
      | "ctorBecomeWith" => calls.push(row.call()),
      | "finishConstructWith" => all.push_back(mem::take(&mut calls)),
      | "init"
      | "beginReceiveWith"
      | "becomeInReceiveWith"
      | "unbecomeInReceiveWith"
      | "finishReceive"
      | "failAndRestartWith"
      | "failAndResume"
      | "stopActor" => {},
      | other => panic!("unexpected action: {other}"),
    }
  }
  all
}

struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  actor: Option<ActorRef>,
  /// The calls of the turn that has begun and not ended.
  turn: Option<Vec<Call>>,
}

impl World {
  fn new(shared: Arc<Shared>) -> Self {
    let strategy = || {
      SupervisorStrategy::one_for_one(100).with_decider(|_, cause| {
        if cause.message().is_some_and(|message| message.contains(RESUME)) {
          Directive::Resume
        } else {
          Directive::Restart
        }
      })
    };
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(strategy));
    let system = ActorSystem::with_setup_and_failure_catcher(
      "HotSwapMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    attach_wait_driver(&system);
    Self { system, shared, actor: None, turn: None }
  }

  fn actor(&self) -> &ActorRef {
    self.actor.as_ref().expect("the run constructs the actor before it sends")
  }

  /// Sends the turn and answers how many behaviours handled it.
  fn send(&mut self, end: End) -> usize {
    let calls = self.turn.take().expect("a turn has begun");
    let before = self.shared.dispatched.lock().unwrap().len();
    self.actor().tell(Turn { calls, end }, self.system.dead_letters());
    self.system.run_until_idle();
    self.shared.dispatched.lock().unwrap().len() - before
  }

  /// Runs one step and answers whether the replay compares after it, with the
  /// number of behaviours that handled the message the step sent, if it sent
  /// one.
  fn apply(&mut self, row: &Row) -> (bool, Option<usize>) {
    match row.name() {
      | "init" | "ctorBecomeWith" => (false, None),
      | "finishConstructWith" => {
        if self.actor.is_none() {
          let shared = Arc::clone(&self.shared);
          let props = Props::new(move || {
            shared.incarnation.fetch_add(1, Ordering::SeqCst);
            Swapper(Arc::clone(&shared))
          });
          self.actor = Some(self.system.actor_of(props));
          self.system.run_until_idle();
        }
        (true, None)
      },
      | "beginReceiveWith" => {
        self.turn = Some(Vec::new());
        (false, None)
      },
      | "becomeInReceiveWith" | "unbecomeInReceiveWith" => {
        self.turn.as_mut().expect("a turn has begun").push(row.call());
        (false, None)
      },
      | "finishReceive" => (true, Some(self.send(End::Return))),
      | "failAndRestartWith" => (true, Some(self.send(End::Panic(RESTART)))),
      | "failAndResume" => (true, Some(self.send(End::Panic(RESUME)))),
      | "stopActor" => {
        let actor = self.actor().clone();
        self.system.stop(&actor);
        self.system.run_until_idle();
        (true, None)
      },
      | other => panic!("unexpected step `{other}`"),
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      stopped: self.actor.as_ref().is_some_and(|actor| self.system.is_actor_terminated(actor)),
      incarnation: self.shared.incarnation.load(Ordering::SeqCst),
      last_dispatched: self.shared.dispatched.lock().unwrap().last().map_or(-1, |number| i64::from(*number)),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// Where the actor first differs from the run.
#[derive(Debug, PartialEq, Eq)]
enum Departure {
  /// At the step of this index and action, the actor shows another state than
  /// the run expects.
  State { index: usize, action: String, expected: Observed, observed: Observed },
  /// The message the step of this index sent was handled this many times, not
  /// once.
  Deliveries { index: usize, action: String, handled: usize },
}

impl fmt::Display for Departure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::State { index, action, expected, observed } => {
        write!(f, "step {index} ({action}): the run expects {expected:?}, the actor shows {observed:?}")
      },
      | Self::Deliveries { index, action, handled } => {
        write!(f, "step {index} ({action}): its message was handled {handled} times, not once")
      },
    }
  }
}

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let shared = Arc::new(Shared { incarnation: AtomicI64::new(-1), ..Shared::default() });
  *shared.constructions.lock().unwrap() = constructions(rows);
  let mut world = World::new(Arc::clone(&shared));
  let check = |index: usize, row: &Row, world: &World, handled: Option<usize>| {
    if let Some(handled) = handled.filter(|handled| *handled != 1) {
      return Err(Departure::Deliveries { index, action: row.action.clone(), handled });
    }
    let observed = world.observe();
    if observed == row.expected() {
      Ok(())
    } else {
      Err(Departure::State { index, action: row.action.clone(), expected: row.expected(), observed })
    }
  };
  for (index, row) in rows.iter().enumerate() {
    let (compares, handled) = world.apply(row);
    if compares {
      check(index, row, &world, handled)?;
    }
  }
  // A run that ends inside a turn has dispatched the turn's message.
  if world.turn.is_some() {
    let handled = world.send(End::Return);
    let last = rows.len() - 1;
    check(last, &rows[last], &world, Some(handled))?;
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  become_in_constructor_test: Option<Vec<Row>>,
  become_multiple_times_in_constructor_test: Option<Vec<Row>>,
  become_with_stacking_in_constructor_test: Option<Vec<Row>>,
  become_with_stacking_multiple_times_in_constructor_test: Option<Vec<Row>>,
  hotswap_with_become_test: Option<Vec<Row>>,
  revert_with_unbecome_test: Option<Vec<Row>>,
  revert_to_initial_on_restart_test: Option<Vec<Row>>,
  clear_stacked_behavior_on_restart_test: Option<Vec<Row>>,
  multi_op_within_single_receive_test: Option<Vec<Row>>,
  replace_keeps_lower_frames_test: Option<Vec<Row>>,
  resume_preserves_stack_test: Option<Vec<Row>>,
  all_actions_reachable_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the hot swap traces");
  [
    ("becomeInConstructorTest", runs.become_in_constructor_test),
    ("becomeMultipleTimesInConstructorTest", runs.become_multiple_times_in_constructor_test),
    ("becomeWithStackingInConstructorTest", runs.become_with_stacking_in_constructor_test),
    ("becomeWithStackingMultipleTimesInConstructorTest", runs.become_with_stacking_multiple_times_in_constructor_test),
    ("hotswapWithBecomeTest", runs.hotswap_with_become_test),
    ("revertWithUnbecomeTest", runs.revert_with_unbecome_test),
    ("revertToInitialOnRestartTest", runs.revert_to_initial_on_restart_test),
    ("clearStackedBehaviorOnRestartTest", runs.clear_stacked_behavior_on_restart_test),
    ("multiOpWithinSingleReceiveTest", runs.multi_op_within_single_receive_test),
    ("replaceKeepsLowerFramesTest", runs.replace_keeps_lower_frames_test),
    ("resumePreservesStackTest", runs.resume_preserves_stack_test),
    ("allActionsReachableTest", runs.all_actions_reachable_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| {
    rows.map(|rows| {
      let rows = rows.into_iter().map(|row| Row { action: canonical(&row.action), ..row }).collect();
      (name, rows)
    })
  })
  .collect()
}

#[test]
fn hot_swap_replays_the_runs() {
  let runs = runs(include_str!("hot_swap_traces.json"));
  assert_eq!(runs.len(), 12, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure}");
    }
  }
}

fn expected_departure(mutant: &str, run: &str) -> Departure {
  let begin = "beginReceiveWith(\"none\")";
  let (index, action, incarnation, model, actor) = match (mutant, run) {
    | ("discard_drops_all", "replaceKeepsLowerFramesTest") => (13, "finishReceive", 0, 0, 1),
    | ("push_replaces_top", "becomeWithStackingMultipleTimesInConstructorTest") => (11, "finishReceive", 0, 0, 3),
    | ("ctor_always_pushes_init", "becomeInConstructorTest") => (3, begin, 0, 0, 1),
    | ("ctor_always_pushes_init", "becomeMultipleTimesInConstructorTest") => (6, begin, 0, 0, 4),
    | ("restart_keeps_stack", "revertToInitialOnRestartTest" | "clearStackedBehaviorOnRestartTest") => {
      (8, begin, 1, 1, 0)
    },
    | ("dispatch_uses_init", "hotswapWithBecomeTest") => (5, begin, 0, 0, 1),
    | ("resume_resets_stack", "resumePreservesStackTest") => (7, begin, 0, 0, 1),
    | _ => panic!("unexpected mutant run: {mutant} {run}"),
  };
  Departure::State {
    index,
    action: action.to_string(),
    expected: Observed { stopped: false, incarnation, last_dispatched: model },
    observed: Observed { stopped: false, incarnation, last_dispatched: actor },
  }
}

#[test]
fn hot_swap_rejects_each_mutant() {
  for (mutant, json) in [
    ("discard_drops_all", include_str!("hot_swap_discard_drops_all_traces.json")),
    ("push_replaces_top", include_str!("hot_swap_push_replaces_top_traces.json")),
    ("ctor_always_pushes_init", include_str!("hot_swap_ctor_always_pushes_init_traces.json")),
    ("restart_keeps_stack", include_str!("hot_swap_restart_keeps_stack_traces.json")),
    ("dispatch_uses_init", include_str!("hot_swap_dispatch_uses_init_traces.json")),
    ("resume_resets_stack", include_str!("hot_swap_resume_resets_stack_traces.json")),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      assert_eq!(replay(&rows), Err(expected_departure(mutant, run)), "{mutant} {run}");
    }
  }
}
