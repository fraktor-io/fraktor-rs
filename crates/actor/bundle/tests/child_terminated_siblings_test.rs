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

// #709: the children an ordinary parent's child-terminated hook receives.
//
// Mirrors Pekko v2.0.0 `dungeon/FaultHandling.scala:327-351`: the hook gets
// `children`, which is every `ChildRestartStats` the parent still holds
// (`dungeon/ChildrenContainer.scala:134-135`, `:197-198`). A child leaves that
// list only when the parent handles its termination
// (`removeChildAndGetStateChange`, `FaultHandling.scala:328`). Whether the
// child is running a message, or has already stopped and its notice is still
// queued, does not matter. Design: docs/design/issue-709-child-terminated-siblings.md.
//
// The last two tests replay the runs of
// crates/actor/kernel/specs/interface/child_terminated_siblings_contract.qnt from the fixture
// child_terminated_siblings_traces.json, which
// scripts/child_terminated_siblings_traces.py writes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

/// One hook call: the name of the child that terminated, and the names of
/// the children the hook was given, in the order it was given them.
use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type HookCall = (String, Vec<String>);
type HookLog = Arc<Mutex<Vec<HookCall>>>;
type Children = Arc<Mutex<Vec<ActorRef>>>;
type Starter = Arc<dyn Fn(&mut ActorContext<'_>) -> Vec<ActorRef> + Send + Sync>;

fn calls(log: &HookLog) -> Vec<HookCall> {
  log.lock().unwrap().clone()
}

fn recording_strategy(log: &HookLog) -> SupervisorStrategy {
  let log = Arc::clone(log);
  SupervisorStrategy::default_strategy().with_child_terminated(move |_context, child, siblings| {
    let names = siblings.iter().map(|sibling| sibling.path().name().to_string()).collect();
    log.lock().unwrap().push((child.path().name().to_string(), names));
  })
}

/// Stops `target` and drives the system from inside its `receive`, so its
/// cell is out of its mailbox while the parent handles `target`'s end.
struct StopAndDrive {
  target: ActorRef,
}

impl Actor for StopAndDrive {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let system = context.system();
    system.stop(&self.target);
    system.run_until_idle();
    Ok(())
  }
}

/// A parent that starts the children `start` names, publishes their handles
/// through `children`, and runs `strategy`'s hook when one of them ends.
struct Parent {
  strategy: SupervisorStrategy,
  children: Children,
  start: Starter,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let started = (self.start)(context);
    *self.children.lock().unwrap() = started;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

fn parent_props(log: &HookLog, children: &Children, start: Starter) -> Props {
  let strategy = recording_strategy(log);
  let children = Arc::clone(children);
  Props::new(move || Parent { strategy: strategy.clone(), children: Arc::clone(&children), start: Arc::clone(&start) })
}

fn start_driver_and_target(context: &mut ActorContext<'_>) -> Vec<ActorRef> {
  let target = context.actor_of(Props::empty(), "b").expect("the parent starts b");
  let stopped = target.clone();
  let driver = context.actor_of(Props::new(move || StopAndDrive { target: stopped.clone() }), "a").expect("a starts");
  vec![driver, target]
}

fn start_two_idle_children(context: &mut ActorContext<'_>) -> Vec<ActorRef> {
  let first = context.actor_of(Props::empty(), "a").expect("the parent starts a");
  let second = context.actor_of(Props::empty(), "b").expect("the parent starts b");
  vec![first, second]
}

// The reported case. `a` is running its `receive` when the nested run has
// the parent handle `b`'s end, so `a`'s cell is out of its mailbox. Pekko
// still counts `a` among the parent's children.
#[test]
fn the_hook_lists_a_sibling_that_is_running_its_receive() {
  let mut system = ActorSystem::new("ChildTerminatedRunningSibling", Arc::new(ChannelBoundary::new()));
  let log: HookLog = HookLog::default();
  let children: Children = Children::default();
  system.actor_of(parent_props(&log, &children, Arc::new(start_driver_and_target)));
  system.run_until_idle();
  let driver = children.lock().unwrap()[0].clone();

  driver.tell("go", system.dead_letters());
  system.run_until_idle();

  assert_eq!(calls(&log), [("b".to_string(), vec!["a".to_string()])]);
}

// Two children stop before the parent handles either notice. When the
// parent handles the first, the second has closed its mailbox, but it is
// still in the parent's children until its own notice is handled.
#[test]
fn the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued() {
  let mut system = ActorSystem::new("ChildTerminatedQueuedSibling", Arc::new(ChannelBoundary::new()));
  let log: HookLog = HookLog::default();
  let children: Children = Children::default();
  system.actor_of(parent_props(&log, &children, Arc::new(start_two_idle_children)));
  system.run_until_idle();
  let started = children.lock().unwrap().clone();

  system.stop(&started[0]);
  system.stop(&started[1]);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&started[0]));
  assert!(system.is_actor_terminated(&started[1]));
  assert_eq!(calls(&log), [("a".to_string(), vec!["b".to_string()]), ("b".to_string(), Vec::new())]);
}

/// One hook call in the model: the child whose notice the parent handled, and
/// the children the hook was given.
#[derive(serde::Deserialize, Clone, Debug, PartialEq, Eq)]
struct ModelCall {
  child: String,
  siblings: BTreeSet<String>,
}

#[derive(serde::Deserialize, Clone, Debug)]
struct Step {
  input: String,
  target: String,
  calls: Vec<ModelCall>,
}

// Written by scripts/child_terminated_siblings_traces.py.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  running_sibling_test: Vec<Step>,
  queued_sibling_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("child_terminated_siblings_traces.json")).expect("decode the child-terminated traces")
}

type Script = Arc<Mutex<Vec<Step>>>;
#[derive(Debug, PartialEq, Eq)]
struct Difference {
  input: String,
  target: String,
  model: Vec<ModelCall>,
  actual: Vec<ModelCall>,
}

type Mismatches = Arc<Mutex<Vec<Difference>>>;

fn observed(log: &HookLog) -> Vec<ModelCall> {
  calls(log)
    .into_iter()
    .map(|(child, siblings)| ModelCall { child, siblings: siblings.into_iter().collect() })
    .collect()
}

fn child_named(children: &Children, name: &str) -> ActorRef {
  let children = children.lock().unwrap();
  children.iter().find(|child| child.path().name() == name).cloned().unwrap_or_else(|| panic!("no child named {name}"))
}

/// A child that, on its next message, runs the steps the model takes while
/// it runs that message, driving the system from inside its `receive`. A
/// difference from the model is written to `mismatches`, since a panic here
/// would be a failure the parent decides.
struct Scripted {
  script: Script,
  children: Children,
  log: HookLog,
  mismatches: Mismatches,
}

impl Actor for Scripted {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let system = context.system();
    let steps = mem::take(&mut *self.script.lock().unwrap());
    for step in steps {
      match step.input.as_str() {
        | "stop" => system.stop(&child_named(&self.children, &step.target)),
        | "parent_run" => system.run_until_idle(),
        | input => panic!("invalid nested input {input}"),
      }
      let actual = observed(&self.log);
      if actual != step.calls {
        self.mismatches.lock().unwrap().push(Difference {
          input: step.input,
          target: step.target,
          model: step.calls,
          actual,
        });
      }
    }
    Ok(())
  }
}

fn assert_handled_children_stopped(system: &ActorSystem, children: &Children, step: &Step) {
  for call in &step.calls {
    let child = child_named(children, &call.child);
    assert!(system.is_actor_terminated(&child), "{} {}: {} has not stopped", step.input, step.target, call.child);
  }
}

/// Replays one run of child_terminated_siblings.qnt on a parent with the
/// children `a` and `b`, and compares the hook calls after every step.
fn replay(name: &str, steps: Vec<Step>) -> Result<(), Difference> {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let log: HookLog = HookLog::default();
  let children: Children = Children::default();
  let mismatches: Mismatches = Mismatches::default();
  let scripts: BTreeMap<&str, Script> = [("a", Script::default()), ("b", Script::default())].into_iter().collect();
  let start: Starter = {
    let (scripts, children, log, mismatches) =
      (scripts.clone(), Arc::clone(&children), Arc::clone(&log), Arc::clone(&mismatches));
    Arc::new(move |context: &mut ActorContext<'_>| {
      scripts
        .iter()
        .map(|(name, script)| {
          let (script, children, log, mismatches) =
            (Arc::clone(script), Arc::clone(&children), Arc::clone(&log), Arc::clone(&mismatches));
          let props = Props::new(move || Scripted {
            script: Arc::clone(&script),
            children: Arc::clone(&children),
            log: Arc::clone(&log),
            mismatches: Arc::clone(&mismatches),
          });
          context.actor_of(props, name).expect("the parent starts its child")
        })
        .collect()
    })
  };
  system.actor_of(parent_props(&log, &children, start));
  system.run_until_idle();

  let mut steps = steps.into_iter();
  while let Some(step) = steps.next() {
    match step.input.as_str() {
      | "ready" => {},
      | "stop" => system.stop(&child_named(&children, &step.target)),
      | "parent_run" => system.run_until_idle(),
      | "begin_receive" => {
        assert_eq!(observed(&log), step.calls, "begin_receive {}", step.target);
        let mut nested = Vec::new();
        let end = loop {
          let next = steps.next().expect("the run ends the receive it began");
          if next.input == "end_receive" {
            break next;
          }
          assert!(matches!(next.input.as_str(), "stop" | "parent_run"), "invalid nested input {}", next.input);
          nested.push(next);
        };
        assert_eq!(end.target, step.target, "the run ends the receive it began");
        *scripts[step.target.as_str()].lock().unwrap() = nested;
        child_named(&children, &step.target).tell("go", system.dead_letters());
        system.run_until_idle();
        if let Some(diff) = mismatches.lock().unwrap().drain(..).next() {
          return Err(diff);
        }
        assert_eq!(observed(&log), end.calls, "end_receive {}", end.target);
        assert_handled_children_stopped(&system, &children, &end);
        continue;
      },
      | input => panic!("unknown input {input}"),
    }
    let actual = observed(&log);
    if actual != step.calls {
      return Err(Difference { input: step.input, target: step.target, model: step.calls, actual });
    }
    assert_handled_children_stopped(&system, &children, &step);
  }
  Ok(())
}

#[test]
fn replay_running_sibling_test() {
  let steps = traces().running_sibling_test;
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs, ["ready", "begin_receive", "stop", "parent_run", "end_receive"]);
  replay("ChildTerminatedReplayRunning", steps).unwrap();
}

#[test]
fn replay_queued_sibling_test() {
  let steps = traces().queued_sibling_test;
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs, ["ready", "stop", "stop", "parent_run"]);
  replay("ChildTerminatedReplayQueued", steps).unwrap();
}

fn rejection(name: &str, fixture: &str, run: fn(Traces) -> Vec<Step>) -> Difference {
  let steps = run(itf::from_str(fixture).expect("decode the mutant's traces"));
  replay(name, steps).expect_err("the real parent must reject the mutant")
}

fn hook(child: &str, siblings: &[&str]) -> ModelCall {
  ModelCall { child: child.into(), siblings: siblings.iter().map(|name| name.to_string()).collect() }
}

// Negative controls (#856): each mutant leaves the hook's children wrong in
// one way, and the real parent rejects its run at the step whose hook call
// differs.
#[test]
fn replay_rejects_a_hook_that_leaves_out_a_running_sibling() {
  let diff = rejection(
    "ChildTerminatedRejectsRunningLeftOut",
    include_str!("child_terminated_siblings_running_sibling_left_out_traces.json"),
    |traces| traces.running_sibling_test,
  );
  assert_eq!(diff.input, "parent_run");
  assert_eq!(diff.target, "");
  assert_eq!(diff.model, [hook("b", &[])]);
  assert_eq!(diff.actual, [hook("b", &["a"])]);
}

#[test]
fn replay_rejects_a_hook_that_leaves_out_a_queued_sibling() {
  let diff = rejection(
    "ChildTerminatedRejectsQueuedLeftOut",
    include_str!("child_terminated_siblings_queued_sibling_left_out_traces.json"),
    |traces| traces.queued_sibling_test,
  );
  assert_eq!(diff.input, "parent_run");
  assert_eq!(diff.target, "");
  assert_eq!(diff.model, [hook("a", &[]), hook("b", &[])]);
  assert_eq!(diff.actual, [hook("a", &["b"]), hook("b", &[])]);
}

#[test]
fn replay_rejects_a_hook_that_keeps_the_terminated_child() {
  let diff = rejection(
    "ChildTerminatedRejectsTerminatedKept",
    include_str!("child_terminated_siblings_terminated_child_kept_traces.json"),
    |traces| traces.queued_sibling_test,
  );
  assert_eq!(diff.input, "parent_run");
  assert_eq!(diff.target, "");
  assert_eq!(diff.model, [hook("a", &["a", "b"]), hook("b", &["b"])]);
  assert_eq!(diff.actual, [hook("a", &["b"]), hook("b", &[])]);
}
