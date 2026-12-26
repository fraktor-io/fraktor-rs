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

//! Replays `../kernel/specs/interface/supervisor_hierarchy_stress_contract.qnt` against a real 3-level
//! supervision tree (`Root -> Parent -> {C1, C2}`) and rejects the
//! `skips_child_cascade` mutant trace.

use core::any::type_name;
use core::fmt;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NodeSnapshot {
  alive: bool,
  incarnation: usize,
}

#[derive(Clone, Debug, Deserialize)]
struct FailureSnapshot {
  decisions: usize,
}

#[derive(Clone, Debug, Deserialize)]
struct StateSnapshot {
  parent: NodeSnapshot,
  c1: NodeSnapshot,
  c2: NodeSnapshot,
  failure: FailureSnapshot,
}

#[derive(Clone, Debug, Deserialize)]
struct TraceStep {
  action: String,
  s: StateSnapshot,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  escalated_restart_cascades_to_surviving_children_test: Vec<TraceStep>,
  stop_kids_excludes_stopped_child_from_cascade_test: Option<Vec<TraceStep>>,
  local_resume_and_stop_decided_once_test: Option<Vec<TraceStep>>,
}

#[derive(Debug, Eq, PartialEq)]
struct StressMismatch {
  step: usize,
  action: String,
  field: &'static str,
  expected: usize,
  observed: usize,
}

#[derive(Clone, Copy, Debug)]
struct MbtFailure {
  directive: Directive,
  depth: u8,
  stop_kids: bool,
  fail_pre: bool,
}

impl fmt::Display for MbtFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "MbtFailure({:?},depth={})", self.directive, self.depth)
  }
}

#[derive(Clone, Copy, Debug)]
struct SpawnChild(&'static str);

#[derive(Default)]
struct TreeCounters {
  parent_incarnation: AtomicUsize,
  parent_pre_restarts_in_incarnation: AtomicUsize,
  c1_incarnation: AtomicUsize,
  c2_incarnation: AtomicUsize,
  c1_ref: Mutex<Option<ActorRef>>,
  c2_ref: Mutex<Option<ActorRef>>,
  parent_ref: Mutex<Option<ActorRef>>,
  cycle_decisions: AtomicUsize,
}

struct MbtChild {
  name: &'static str,
  counters: Arc<TreeCounters>,
  pre_restart_called: bool,
}

impl Actor for MbtChild {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.name == "c1" {
      self.counters.c1_incarnation.store(1, Ordering::Release);
    } else {
      self.counters.c2_incarnation.store(1, Ordering::Release);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    assert!(!self.pre_restart_called, "preRestart called twice on {}", self.name);
    self.pre_restart_called = true;
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if self.name == "c1" {
      self.counters.c1_incarnation.fetch_add(1, Ordering::AcqRel);
    } else {
      self.counters.c2_incarnation.fetch_add(1, Ordering::AcqRel);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(f) = message.downcast_ref::<MbtFailure>().copied() {
      return Err(ActorError::custom(f));
    }
    if message == "ping" {
      context.sender().tell("pong", context.self_ref());
    }
    Ok(())
  }
}

struct MbtParent {
  counters: Arc<TreeCounters>,
  pre_restart_called: bool,
}

impl MbtParent {
  fn spawn_named(&self, context: &mut ActorContext<'_>, name: &'static str) {
    let counters = Arc::clone(&self.counters);
    let props = Props::new(move || MbtChild { name, counters: Arc::clone(&counters), pre_restart_called: false });
    let child = context.actor_of(props, name).expect("spawn child");
    if name == "c1" {
      *self.counters.c1_ref.lock().expect("c1 lock") = Some(child);
    } else {
      *self.counters.c2_ref.lock().expect("c2 lock") = Some(child);
    }
  }
}

impl Actor for MbtParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.counters.parent_incarnation.store(1, Ordering::Release);
    self.counters.parent_pre_restarts_in_incarnation.store(0, Ordering::Release);
    *self.counters.parent_ref.lock().expect("parent lock") = Some(context.self_ref());
    self.spawn_named(context, "c1");
    self.spawn_named(context, "c2");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    assert!(!self.pre_restart_called, "preRestart called twice on parent");
    self.pre_restart_called = true;
    let calls = self.counters.parent_pre_restarts_in_incarnation.fetch_add(1, Ordering::AcqRel) + 1;
    assert!(calls <= 1, "preRestartOncePerIncarnation violated on parent");
    if let Ok(Some(f)) = reason.with_ref::<MbtFailure, _>(|v| *v) {
      if f.stop_kids {
        if let Some(c1) = context.child("c1") {
          context.stop(&c1);
        }
      }
      if f.fail_pre {
        return Err(ActorError::custom(f));
      }
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.counters.parent_incarnation.fetch_add(1, Ordering::AcqRel);
    self.counters.parent_pre_restarts_in_incarnation.store(0, Ordering::Release);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let counters = Arc::clone(&self.counters);
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_, cause| {
        if let Ok(Some(f)) = cause.with_ref::<MbtFailure, _>(|v| *v) {
          if f.depth > 0 {
            return Directive::Escalate;
          }
          counters.cycle_decisions.fetch_add(1, Ordering::AcqRel);
          return f.directive;
        }
        Directive::Escalate
      },
    )
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>().copied() {
      self.spawn_named(context, name);
      context.sender().tell("spawned", context.self_ref());
    } else if message == "ping" {
      context.sender().tell("pong", context.self_ref());
    }
    Ok(())
  }
}

struct MbtRoot {
  counters: Arc<TreeCounters>,
}

impl Actor for MbtRoot {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let counters = Arc::clone(&self.counters);
    let props = Props::new(move || MbtParent { counters: Arc::clone(&counters), pre_restart_called: false });
    let parent = context.actor_of(props, "parent").expect("spawn parent");
    *self.counters.parent_ref.lock().expect("parent lock") = Some(parent);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let counters = Arc::clone(&self.counters);
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_, cause| {
        counters.cycle_decisions.fetch_add(1, Ordering::AcqRel);
        if let Ok(Some(f)) = cause.with_ref::<MbtFailure, _>(|v| *v) {
          return f.directive;
        }
        Directive::Restart
      },
    )
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn parse_fail_action(action: &str) -> (&'static str, MbtFailure) {
  let inner = action.strip_prefix("failChild(").and_then(|s| s.strip_suffix(')')).expect("failChild action");
  let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
  let target = if parts[0] == "NC1" { "c1" } else { "c2" };
  let depth: u8 = parts[1].parse().expect("depth");
  let directive = match parts[2] {
    | "DResume" => Directive::Resume,
    | "DRestart" => Directive::Restart,
    | "DStop" => Directive::Stop,
    | other => panic!("unexpected directive {other}"),
  };
  let stop_kids = parts[3] == "true";
  let fail_pre = parts[4] == "true";
  (target, MbtFailure { directive, depth, stop_kids, fail_pre })
}

fn wait_for_alive(spec: &mut FraktorSpec, target: &ActorRef) {
  let sender = spec.test_actor();
  target.tell("ping", sender);
  spec.expect_msg(&"pong");
}

fn check_node(
  step: usize,
  action: &str,
  field: &'static str,
  expected: usize,
  observed: usize,
) -> Result<(), StressMismatch> {
  if expected != observed {
    return Err(StressMismatch { step, action: action.to_string(), field, expected, observed });
  }
  Ok(())
}

fn replay_trace(steps: &[TraceStep]) -> Result<(), StressMismatch> {
  let mut spec = FraktorSpec::new("SupervisorHierarchyStressMbt");
  let counters = Arc::new(TreeCounters::default());
  let filters = [
    EventFilter::typed(type_name::<MbtFailure>()),
    EventFilter::typed("PreRestartException"),
    EventFilter::warning().start("MbtFailure"),
    EventFilter::error().start("MbtFailure"),
  ];
  let wait = spec.test_kit_settings().dilated(Duration::from_secs(2));
  let result = spec.filter_events(&filters, |spec| {
    let root_counters = Arc::clone(&counters);
    spec
      .system_mut()
      .actor_of_named(Props::new(move || MbtRoot { counters: Arc::clone(&root_counters) }), "root")
      .expect("root");
    spec.await_cond(
      || {
        counters.parent_ref.lock().expect("p").is_some()
          && counters.c1_ref.lock().expect("c1").is_some()
          && counters.c2_ref.lock().expect("c2").is_some()
      },
      wait,
    );
    let mut last_decisions = 0usize;
    for (idx, step) in steps.iter().enumerate() {
      let action = step.action.as_str();
      if action.starts_with("failChild(") {
        counters.cycle_decisions.store(0, Ordering::Release);
        let (target_name, failure) = parse_fail_action(action);
        let target = if target_name == "c1" {
          counters.c1_ref.lock().expect("c1").clone().expect("c1 ref")
        } else {
          counters.c2_ref.lock().expect("c2").clone().expect("c2 ref")
        };
        target.tell(failure, spec.test_actor());
      } else if action == "childRecreate(NC2)" {
        let expected_parent = step.s.parent.incarnation;
        spec.await_cond(|| counters.parent_incarnation.load(Ordering::Acquire) >= expected_parent, wait);
        let c2 = counters.c2_ref.lock().expect("c2").clone().expect("c2 ref");
        wait_for_alive(spec, &c2);
        let expected_c2 = step.s.c2.incarnation;
        let observed_c2 = counters.c2_incarnation.load(Ordering::Acquire);
        check_node(idx, action, "c2.incarnation", expected_c2, observed_c2)?;
      } else if action == "finishCycle" {
        let parent = counters.parent_ref.lock().expect("p").clone().expect("p ref");
        wait_for_alive(spec, &parent);
        if step.s.c1.alive {
          let c1 = counters.c1_ref.lock().expect("c1").clone().expect("c1 ref");
          wait_for_alive(spec, &c1);
        } else {
          let c1 = counters.c1_ref.lock().expect("c1").clone().expect("c1 ref");
          spec.await_cond(|| c1.is_terminated(), wait);
        }
        if step.s.c2.alive {
          let c2 = counters.c2_ref.lock().expect("c2").clone().expect("c2 ref");
          wait_for_alive(spec, &c2);
        }
        check_node(
          idx,
          action,
          "parent.incarnation",
          step.s.parent.incarnation,
          counters.parent_incarnation.load(Ordering::Acquire),
        )?;
        if step.s.c1.alive {
          check_node(
            idx,
            action,
            "c1.incarnation",
            step.s.c1.incarnation,
            counters.c1_incarnation.load(Ordering::Acquire),
          )?;
        }
        if step.s.c2.alive {
          check_node(
            idx,
            action,
            "c2.incarnation",
            step.s.c2.incarnation,
            counters.c2_incarnation.load(Ordering::Acquire),
          )?;
        }
        check_node(idx, action, "failure.decisions", last_decisions, counters.cycle_decisions.load(Ordering::Acquire))?;
      } else if action == "respawnChild(NC1)" {
        let parent = counters.parent_ref.lock().expect("p").clone().expect("p ref");
        parent.tell(SpawnChild("c1"), spec.test_actor());
        spec.expect_msg(&"spawned");
        let c1 = counters.c1_ref.lock().expect("c1").clone().expect("c1 ref");
        wait_for_alive(spec, &c1);
        check_node(
          idx,
          action,
          "c1.incarnation",
          step.s.c1.incarnation,
          counters.c1_incarnation.load(Ordering::Acquire),
        )?;
      } else if action == "rootHandleEscalation" || action == "parentHandleFailure" {
        last_decisions = step.s.failure.decisions;
      }
    }
    Ok(())
  });
  spec.terminate();
  result
}

#[test]
fn supervisor_hierarchy_stress_replays_the_quint_runs() {
  let traces: Traces = itf::from_str(include_str!("../supervisor_hierarchy_stress_traces.json")).expect("Quint traces");
  assert_eq!(replay_trace(&traces.escalated_restart_cascades_to_surviving_children_test), Ok(()));
  assert_eq!(
    replay_trace(traces.stop_kids_excludes_stopped_child_from_cascade_test.as_deref().expect("stopKids run")),
    Ok(()),
  );
  assert_eq!(replay_trace(traces.local_resume_and_stop_decided_once_test.as_deref().expect("localResume run")), Ok(()));
}

#[test]
fn supervisor_hierarchy_stress_rejects_skipped_child_cascade() {
  let traces: Traces = itf::from_str(include_str!("../supervisor_hierarchy_stress_skips_child_cascade_traces.json"))
    .expect("Quint mutant traces");
  let mismatch = replay_trace(&traces.escalated_restart_cascades_to_surviving_children_test)
    .expect_err("real runtime restarts surviving c2 when parent restarts");
  assert_eq!(
    mismatch,
    StressMismatch {
      step: 7,
      action: "childRecreate(NC2)".to_string(),
      field: "c2.incarnation",
      expected: 1,
      observed: 2,
    },
  );
}
