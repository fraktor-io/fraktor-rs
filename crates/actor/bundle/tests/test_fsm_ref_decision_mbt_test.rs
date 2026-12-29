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

//! Replays fixed traces of `../../actor-testkit/bundle/specs/interface/test_fsm_ref_decision_contract.qnt` against a real `TestFsmRef`.
//!
//! The model says what Pekko's `TestFSMRef` observes while a failed
//! machine's parent decides, and while the decision's stop or restart
//! waits for the machine's one child: the decision count, the instance the
//! test reads, whether the child has stopped, and how a call ended. The
//! driver performs each model action on the real machine and reads the
//! same values back:
//!
//! - `init`: the fixture of `WaitingDecision` up to the failure, with the
//!   parent's directive and the child's dispatcher picked by the model;
//! - `decide`: the parent's turn, then the machine's turn on the decision.
//!   A calling-thread child processes its stop in that turn. A child on
//!   the default dispatcher is still waiting to run;
//! - `queueDecision`, `receiveDecision`: the two turns driven separately;
//! - `childStops`: the rest of the system's work;
//! - `setStateStep`, `startTimer`, `cancelTimer`: the `TestFsmRef` calls.
//!
//! Regenerate the sampled traces with `python3 scripts/test_fsm_ref_decision_fixtures.py`.
//! Regenerate the queued restart with `python3 scripts/quint_run_fixtures.py test_fsm_ref_decision`.

use core::time::Duration;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{
  fsm::{Fsm, FsmState, FsmView},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "TestFSMRefDecisionMbt";
const FIXTURE: &str = include_str!("fixtures/test_fsm_ref_decision/0x1756.txt");
const QUEUED_RESTART_TRACE: &str = include_str!("fixtures/test_fsm_ref_decision/queued_restart_traces.json");

/// Long enough that no timer fires while a trace runs.
const NEVER: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq)]
struct Data {
  generation: usize,
  label: &'static str,
}

/// The machine of `test_fsm_ref_held_decision_test`: state 1 moves to 2 on
/// `"advance"`, and state 2 fails on `"fail-in-state"`.
fn failing_fsm(context: &mut ActorContext<'_>, generation: usize) -> Fsm<u8, Data> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, Data { generation, label: "initial" });
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    if event.downcast_ref::<&str>() == Some(&"advance") {
      return Ok(Some(FsmState::goto(2).using(Data { generation: data.generation, label: "advanced" })));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &Data| {
    assert!(event.downcast_ref::<&str>() != Some(&"fail-in-state"), "held decision in the state function");
    Ok(Some(FsmState::stay()))
  });
  fsm
}

fn idle_fsm(context: &mut ActorContext<'_>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  fsm.when(0, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}

struct DecidingParent {
  decisions: Arc<AtomicUsize>,
  directive: Directive,
}

impl Actor for DecidingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (decisions, directive) = (self.decisions.clone(), self.directive);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        decisions.fetch_add(1, Ordering::Relaxed);
        directive
      })
      .with_logging_enabled(false)
  }
}

/// Takes no message: the plain child, and the actor whose message marks a
/// step.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct World {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  generations: Arc<AtomicUsize>,
  step_boundary: ActorRef,
  child: ActorRef,
  _calling_thread_child: Option<TestFsmRef<u8, ()>>,
  fsm: TestFsmRef<u8, Data>,
}

impl World {
  fn new(directive: Directive, calling_thread_child: bool) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    let step_boundary = spec.system_mut().actor_of(Props::new(|| Idle));
    spec.system_mut().run_until_idle();
    let generations = Arc::new(AtomicUsize::new(0));
    let machine_generations = generations.clone();
    let factory = move |context: &mut ActorContext<'_>| {
      failing_fsm(context, machine_generations.fetch_add(1, Ordering::Relaxed) + 1)
    };
    let fsm = TestFsmRef::with_supervisor(spec.system_mut(), factory, &parent);
    let (child, calling_thread_child) = if calling_thread_child {
      let child = TestFsmRef::with_supervisor(spec.system_mut(), idle_fsm, &fsm.actor_ref());
      (child.actor_ref(), Some(child))
    } else {
      let strategy = SupervisorStrategy::one_for_one(10).with_logging_enabled(false);
      (spec.system().downgrade().spawn_child(&fsm.actor_ref(), Props::new(|| Idle), Some("child"), strategy), None)
    };
    spec.system_mut().run_until_idle();
    let dead_letters = spec.system().dead_letters();
    fsm.tell("advance", dead_letters.clone());
    fsm.start_single_timer("named", Message::new("tick"), NEVER);
    fsm.tell("fail-in-state", dead_letters);
    Self { spec, decisions, generations, step_boundary, child, _calling_thread_child: calling_thread_child, fsm }
  }

  /// Runs the system turns queued so far and stops at the idle actor's
  /// message, so the child's own stop is not run.
  fn step(&mut self) {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    assert!(self.spec.system_mut().run_one(), "the idle actor takes the step message");
  }

  /// Makes a `TestFsmRef` call and names how it ended, as the model does.
  fn call(&self, call: impl FnOnce(&TestFsmRef<u8, Data>)) -> CallOutcome {
    match panic::catch_unwind(AssertUnwindSafe(|| call(&self.fsm))) {
      | Ok(()) => CallOutcome::Applied,
      | Err(error) if panic_message(error.as_ref()) == "underlying actor is terminated" => CallOutcome::Terminated,
      | Err(error) => panic::resume_unwind(error),
    }
  }

  fn observed(&self) -> Observed {
    let read = panic::catch_unwind(AssertUnwindSafe(|| Observed {
      readable: true,
      state: self.fsm.state_name(),
      data_gen: self.fsm.state_data().generation,
      named: self.fsm.is_timer_active("named"),
      other: self.fsm.is_timer_active("other"),
    }));
    match read {
      | Ok(observed) => observed,
      | Err(error) if panic_message(error.as_ref()) == "underlying actor is terminated" => {
        Observed { readable: false, state: 0, data_gen: 0, named: false, other: false }
      },
      | Err(error) => panic::resume_unwind(error),
    }
  }

  fn state(&self, last_call: CallOutcome) -> DecisionState {
    DecisionState {
      decisions: self.decisions.load(Ordering::Relaxed),
      generation: self.generations.load(Ordering::Relaxed),
      child_stopped: self.spec.system().is_actor_terminated(&self.child),
      observed: self.observed(),
      last_call,
    }
  }

  fn apply(&mut self, action: [&str; 4]) -> CallOutcome {
    match action {
      | ["decide", "-", "-", "-"] => {
        self.step();
        CallOutcome::None
      },
      | ["queueDecision" | "receiveDecision", "-", "-", "-"] => {
        self.step();
        CallOutcome::None
      },
      | ["childStops", "-", "-", "-"] => {
        self.spec.system_mut().run_until_idle();
        CallOutcome::None
      },
      | ["setStateStep", "-", "-", target] => self.call(|fsm| fsm.set_state(Some(target.parse().unwrap()), None, None)),
      | ["startTimer", "-", "-", "-"] => self.call(|fsm| fsm.start_single_timer("other", Message::new("tick"), NEVER)),
      | ["cancelTimer", "-", "-", "-"] => self.call(|fsm| fsm.cancel_timer("named")),
      | _ => panic!("unexpected action {action:?}"),
    }
  }
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
  payload.downcast_ref::<String>().map(String::as_str).or_else(|| payload.downcast_ref::<&str>().copied()).unwrap_or("")
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  readable: bool,
  state: u8,
  data_gen: usize,
  named: bool,
  other: bool,
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum CallOutcome {
  None,
  Applied,
  Terminated,
}

#[derive(Debug, PartialEq, Eq)]
struct DecisionState {
  decisions: usize,
  generation: usize,
  child_stopped: bool,
  observed: Observed,
  last_call: CallOutcome,
}

fn parse_step(line: &str) -> ([&str; 4], DecisionState) {
  let fields: Vec<_> = line.split_ascii_whitespace().collect();
  let [action, directive, child, target, decisions, generation, child_stopped, readable, state, data_gen, named, other, last_call] =
    fields.as_slice()
  else {
    panic!("invalid fixture step {line:?}");
  };
  let last_call = match *last_call {
    | "none" => CallOutcome::None,
    | "applied" => CallOutcome::Applied,
    | "terminated" => CallOutcome::Terminated,
    | _ => panic!("unknown call outcome {last_call:?}"),
  };
  let expected = DecisionState {
    decisions: decisions.parse().unwrap(),
    generation: generation.parse().unwrap(),
    child_stopped: child_stopped.parse().unwrap(),
    observed: Observed {
      readable: readable.parse().unwrap(),
      state: state.parse().unwrap(),
      data_gen: data_gen.parse().unwrap(),
      named: named.parse().unwrap(),
      other: other.parse().unwrap(),
    },
    last_call,
  };
  ([action, directive, child, target], expected)
}

fn start_world(action: [&str; 4]) -> World {
  let ["init", directive, child, "-"] = action else {
    panic!("expected init, got {action:?}");
  };
  let directive = match directive {
    | "resume" => Directive::Resume,
    | "restart" => Directive::Restart,
    | "stop" => Directive::Stop,
    | _ => panic!("unknown directive {directive:?}"),
  };
  let calling_thread_child = match child {
    | "plain" => false,
    | "callingThread" => true,
    | _ => panic!("unknown child dispatcher {child:?}"),
  };
  World::new(directive, calling_thread_child)
}

#[test]
fn test_fsm_ref_decision_mbt() {
  for (trace, steps) in FIXTURE.trim_end().split("\n\n").enumerate() {
    let mut steps = steps.lines().filter(|line| !line.starts_with('#'));
    let (init, expected) = parse_step(steps.next().expect("each trace starts with init"));
    let mut world = start_world(init);
    assert_eq!(world.state(CallOutcome::None), expected, "trace {trace}: {init:?}");
    for (index, line) in steps.enumerate() {
      let (action, expected) = parse_step(line);
      let outcome = world.apply(action);
      assert_eq!(world.state(outcome), expected, "trace {trace}, step {}: {action:?}", index + 1);
    }
    world.spec.terminate();
  }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelMachine {
  generation: usize,
  child_stopped: bool,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueuedRestartStep {
  action: String,
  decisions: usize,
  machine: ModelMachine,
  observed: Observed,
  last_call: CallOutcome,
}

#[derive(serde::Deserialize)]
struct QueuedRestartTrace {
  #[serde(rename = "queuedRestartLetsDirectCallsFinishTest")]
  steps: Vec<QueuedRestartStep>,
}

fn replay_queued_restart(before_read: impl Fn(&mut World, &str)) -> Result<(), String> {
  let trace: QueuedRestartTrace = itf::from_str(QUEUED_RESTART_TRACE).expect("decode the queued restart trace");
  let mut world = World::new(Directive::Restart, true);
  for step in trace.steps {
    let action = step.action.as_str();
    let outcome = match action {
      | "initWith(\"restart\", \"callingThread\")" => CallOutcome::None,
      | "setState(1)" => world.apply(["setStateStep", "-", "-", "1"]),
      | _ => world.apply([action, "-", "-", "-"]),
    };
    before_read(&mut world, action);
    let expected = DecisionState {
      decisions: step.decisions,
      generation: step.machine.generation,
      child_stopped: step.machine.child_stopped,
      observed: step.observed,
      last_call: step.last_call,
    };
    let observed = world.state(outcome);
    if observed != expected {
      world.spec.terminate();
      return Err(format!("{action}: model {expected:?}, system {observed:?}"));
    }
  }
  world.spec.terminate();
  Ok(())
}

#[test]
fn queued_restart_replays_on_the_retained_instance() {
  replay_queued_restart(|_, _| {}).unwrap_or_else(|difference| panic!("{difference}"));
}

#[test]
fn queued_restart_replay_rejects_an_early_mailbox_turn() {
  let difference = replay_queued_restart(|world, action| {
    if action == "setState(1)" {
      world.step();
    }
  })
  .expect_err("taking Recreate before reading set_state must differ from the model");
  assert!(
    difference.starts_with("setState(1):")
      && difference.contains("system DecisionState { decisions: 1, generation: 2,"),
    "{difference}"
  );
}
