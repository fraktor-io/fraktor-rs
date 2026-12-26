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

//! Replays the named runs of `../kernel/specs/interface/supervisor_strategy_contract.qnt` (#2086) against
//! `ActorSystem` for `OneForOneStrategy`, `AllForOneStrategy`, temporary
//! actors (`max_retries = 0`), same-instance restart hook order, and nested
//! hierarchy bulk restarts.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::supervision::{ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy},
  actor::{Actor, ActorContext, Props},
  message::Message,
};
use serde::Deserialize;

use core::any::Any;
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum StrategyKind {
  OneForOne,
  AllForOne,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Config {
  top_strategy: StrategyKind,
  mid_strategy: StrategyKind,
  max_retries: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelActorState {
  alive: bool,
  restarts: usize,
  pre_start_count: usize,
  pre_restart_count: usize,
  post_restart_count: usize,
  post_stop_count: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct ModelTree {
  s1: ModelActorState,
  mid: ModelActorState,
  w1: ModelActorState,
  w2: ModelActorState,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelLast {
  hook_order_ok: bool,
  parent_before_children_ok: bool,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  cfg: Config,
  tree: ModelTree,
  last: ModelLast,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  one_for_one_same_instance_restart_hooks_test: Vec<Step>,
  one_for_one_multiple_children_isolated_test: Vec<Step>,
  temporary_actor_not_restarted_test: Vec<Step>,
  all_for_one_sibling_bulk_restart_test: Vec<Step>,
  nested_all_for_one_cascade_restart_test: Vec<Step>,
  nested_one_for_one_boss_cascade_restart_test: Vec<Step>,
  bug_one_for_one_restarts_siblings_test: Vec<Step>,
  bug_all_for_one_skips_siblings_test: Vec<Step>,
  bug_temporary_restarts_test: Vec<Step>,
  bug_cascade_skips_children_test: Vec<Step>,
  bug_hook_order_swapped_test: Vec<Step>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActorSlot {
  S1,
  Mid,
  W1,
  W2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HookKind {
  PreStart,
  PreRestart,
  PostRestart,
  PostStop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  tree: ModelTree,
  last: ModelLast,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  actual: Observed,
}

#[derive(Default)]
struct SharedLog {
  events: Vec<(ActorSlot, HookKind)>,
}

impl SharedLog {
  fn record(&mut self, slot: ActorSlot, kind: HookKind) {
    self.events.push((slot, kind));
  }

  fn actor_state(&self, slot: ActorSlot) -> ModelActorState {
    let mut pre_start_count = 0;
    let mut pre_restart_count = 0;
    let mut post_restart_count = 0;
    let mut post_stop_count = 0;
    for &(s, kind) in &self.events {
      if s != slot {
        continue;
      }
      match kind {
        | HookKind::PreStart => pre_start_count += 1,
        | HookKind::PreRestart => pre_restart_count += 1,
        | HookKind::PostRestart => post_restart_count += 1,
        | HookKind::PostStop => post_stop_count += 1,
      }
    }
    ModelActorState {
      alive: post_stop_count == 0,
      restarts: post_restart_count,
      pre_start_count,
      pre_restart_count,
      post_restart_count,
      post_stop_count,
    }
  }

  fn step_order_checks(&self, since: usize) -> ModelLast {
    let slice = &self.events[since..];
    let mut hook_order_ok = true;
    for slot in [ActorSlot::S1, ActorSlot::Mid, ActorSlot::W1, ActorSlot::W2] {
      let restart_hooks: Vec<HookKind> = slice
        .iter()
        .filter(|&&(s, k)| s == slot && matches!(k, HookKind::PreRestart | HookKind::PostRestart))
        .map(|&(_, k)| k)
        .collect();
      if !restart_hooks.is_empty() && restart_hooks != [HookKind::PreRestart, HookKind::PostRestart] {
        hook_order_ok = false;
      }
    }
    let mid_post = slice.iter().position(|&e| e == (ActorSlot::Mid, HookKind::PostRestart));
    let parent_before_children_ok = match mid_post {
      | None => true,
      | Some(mid_idx) => slice.iter().enumerate().all(|(idx, &(slot, kind))| {
        if matches!(slot, ActorSlot::W1 | ActorSlot::W2) && kind == HookKind::PreRestart {
          mid_idx < idx
        } else {
          true
        }
      }),
    };
    ModelLast { hook_order_ok, parent_before_children_ok }
  }
}

struct SpawnChild {
  name: &'static str,
  props: Props,
}

struct SupervisorNode {
  slot: Option<ActorSlot>,
  strategy: SupervisorStrategy,
  log: Arc<Mutex<SharedLog>>,
}

impl Actor for SupervisorNode {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(slot) = self.slot {
      self.log.lock().unwrap().record(slot, HookKind::PreStart);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    // Keep surviving children across restart, as Pekko's test Supervisor and CountDownActor do.
    if let Some(slot) = self.slot {
      self.log.lock().unwrap().record(slot, HookKind::PreRestart);
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if let Some(slot) = self.slot {
      self.log.lock().unwrap().record(slot, HookKind::PostRestart);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(slot) = self.slot {
      self.log.lock().unwrap().record(slot, HookKind::PostStop);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(req) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(req.props.clone(), req.name).expect("supervisor spawns child");
      context.tell(&context.sender(), child);
    } else if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.tell(&context.sender(), "pong");
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct LeafNode {
  slot: ActorSlot,
  log: Arc<Mutex<SharedLog>>,
}

impl Actor for LeafNode {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().unwrap().record(self.slot, HookKind::PreStart);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().record(self.slot, HookKind::PreRestart);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().record(self.slot, HookKind::PostRestart);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().unwrap().record(self.slot, HookKind::PostStop);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("ping") => context.tell(&context.sender(), "pong"),
      | Some("die") => panic!("expected failure"),
      | _ => {},
    }
    Ok(())
  }
}

fn make_strategy(kind: StrategyKind, max_retries: u32, next_directive: Arc<Mutex<Directive>>) -> SupervisorStrategy {
  let base = match kind {
    | StrategyKind::OneForOne => {
      SupervisorStrategy::one_for_one_with_window(RestartLimit::new(max_retries), RestartWindow::Unbounded)
    },
    | StrategyKind::AllForOne => {
      SupervisorStrategy::all_for_one_with_window(RestartLimit::new(max_retries), RestartWindow::Unbounded)
    },
  };
  base.with_decider(move |_, _| *next_directive.lock().unwrap())
}

fn ask(system: &mut ActorSystem, target: &ActorRef, message: impl Any + Send + Sync) -> Message {
  let reply = target.ask(message);
  system.run_until_idle();
  reply.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("actor answers")
}

fn assert_ping(system: &mut ActorSystem, target: &ActorRef) {
  let reply = ask(system, target, "ping");
  assert_eq!(reply.downcast_ref::<&'static str>().copied(), Some("pong"));
}

fn parse_directive(action: &str) -> Directive {
  if action.contains("DRestart") {
    Directive::Restart
  } else if action.contains("DStop") {
    Directive::Stop
  } else {
    panic!("unexpected directive in action {action}");
  }
}

fn replay(steps: &[Step]) -> Result<(), Box<Difference>> {
  assert!(!steps.is_empty(), "trace must not be empty");
  let cfg = &steps[0].cfg;
  let mut system = ActorSystem::new("SupervisorStrategyMbt", Arc::new(ChannelBoundary::new()));
  let log = Arc::new(Mutex::new(SharedLog::default()));
  let top_dir = Arc::new(Mutex::new(Directive::Restart));
  let mid_dir = Arc::new(Mutex::new(Directive::Restart));

  let top_strategy = make_strategy(cfg.top_strategy, cfg.max_retries, Arc::clone(&top_dir));
  let mid_strategy = make_strategy(cfg.mid_strategy, cfg.max_retries, Arc::clone(&mid_dir));

  let top = system.actor_of(Props::new({
    let log = Arc::clone(&log);
    move || SupervisorNode { slot: None, strategy: top_strategy.clone(), log: Arc::clone(&log) }
  }));
  system.run_until_idle();

  let s1_props = Props::new({
    let log = Arc::clone(&log);
    move || LeafNode { slot: ActorSlot::S1, log: Arc::clone(&log) }
  });
  let s1 = ask(&mut system, &top, SpawnChild { name: "s1", props: s1_props })
    .downcast_ref::<ActorRef>()
    .expect("top returns s1")
    .clone();

  let mid_props = Props::new({
    let log = Arc::clone(&log);
    move || SupervisorNode { slot: Some(ActorSlot::Mid), strategy: mid_strategy.clone(), log: Arc::clone(&log) }
  });
  let mid = ask(&mut system, &top, SpawnChild { name: "mid", props: mid_props })
    .downcast_ref::<ActorRef>()
    .expect("top returns mid")
    .clone();

  let w1_props = Props::new({
    let log = Arc::clone(&log);
    move || LeafNode { slot: ActorSlot::W1, log: Arc::clone(&log) }
  });
  let w1 = ask(&mut system, &mid, SpawnChild { name: "w1", props: w1_props })
    .downcast_ref::<ActorRef>()
    .expect("mid returns w1")
    .clone();

  let w2_props = Props::new({
    let log = Arc::clone(&log);
    move || LeafNode { slot: ActorSlot::W2, log: Arc::clone(&log) }
  });
  let w2 = ask(&mut system, &mid, SpawnChild { name: "w2", props: w2_props })
    .downcast_ref::<ActorRef>()
    .expect("mid returns w2")
    .clone();

  system.run_until_idle();

  for step in steps {
    let since = log.lock().unwrap().events.len();
    if step.action.starts_with("initWith(") || step.action == "idle" {
      // No failure injected on init or idle.
    } else if step.action.starts_with("failS1(") {
      *top_dir.lock().unwrap() = parse_directive(&step.action);
      s1.tell("die", top.clone());
    } else if step.action.starts_with("failW1Local(") {
      *mid_dir.lock().unwrap() = parse_directive(&step.action);
      w1.tell("die", mid.clone());
    } else if step.action.starts_with("failW2Local(") {
      *mid_dir.lock().unwrap() = parse_directive(&step.action);
      w2.tell("die", mid.clone());
    } else if step.action.starts_with("failW1Escalate(") {
      *mid_dir.lock().unwrap() = Directive::Escalate;
      *top_dir.lock().unwrap() = parse_directive(&step.action);
      w1.tell("die", mid.clone());
    } else {
      panic!("unrecognized action {}", step.action);
    }
    system.run_until_idle();

    let (actual_tree, actual_last) = {
      let guard = log.lock().unwrap();
      let tree = ModelTree {
        s1: guard.actor_state(ActorSlot::S1),
        mid: guard.actor_state(ActorSlot::Mid),
        w1: guard.actor_state(ActorSlot::W1),
        w2: guard.actor_state(ActorSlot::W2),
      };
      let last = guard.step_order_checks(since);
      (tree, last)
    };

    // Every surviving or restarted actor must still process messages cleanly.
    if actual_tree.s1.alive {
      assert_ping(&mut system, &s1);
    }
    if actual_tree.mid.alive {
      assert_ping(&mut system, &mid);
    }
    if actual_tree.w1.alive {
      assert_ping(&mut system, &w1);
    }
    if actual_tree.w2.alive {
      assert_ping(&mut system, &w2);
    }

    let actual = Observed { tree: actual_tree, last: actual_last };
    let model = Observed { tree: step.tree.clone(), last: step.last.clone() };
    if actual != model {
      return Err(Box::new(Difference { action: step.action.clone(), model, actual }));
    }
  }
  Ok(())
}

#[test]
fn supervisor_strategy_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("supervisor_strategy_traces.json")).unwrap();
  for (name, steps) in [
    ("oneForOneSameInstanceRestartHooksTest", &traces.one_for_one_same_instance_restart_hooks_test),
    ("oneForOneMultipleChildrenIsolatedTest", &traces.one_for_one_multiple_children_isolated_test),
    ("temporaryActorNotRestartedTest", &traces.temporary_actor_not_restarted_test),
    ("allForOneSiblingBulkRestartTest", &traces.all_for_one_sibling_bulk_restart_test),
    ("nestedAllForOneCascadeRestartTest", &traces.nested_all_for_one_cascade_restart_test),
    ("nestedOneForOneBossCascadeRestartTest", &traces.nested_one_for_one_boss_cascade_restart_test),
  ] {
    assert!(!steps.is_empty(), "{name} trace must not be empty");
    replay(steps).unwrap_or_else(|diff| panic!("{name} diverged at {}: {diff:#?}", diff.action));
  }
}

#[test]
fn supervisor_strategy_rejects_broken_mutants() {
  let m1: Traces =
    itf::from_str(include_str!("supervisor_strategy_one_for_one_restarts_siblings_traces.json")).unwrap();
  let d1 = replay(&m1.bug_one_for_one_restarts_siblings_test).unwrap_err();
  assert_eq!(d1.action, "failW1Local(DRestart)");
  assert_eq!((d1.model.tree.w2.restarts, d1.actual.tree.w2.restarts), (1, 0));

  let m2: Traces = itf::from_str(include_str!("supervisor_strategy_all_for_one_skips_siblings_traces.json")).unwrap();
  let d2 = replay(&m2.bug_all_for_one_skips_siblings_test).unwrap_err();
  assert_eq!(d2.action, "failW1Local(DRestart)");
  assert_eq!((d2.model.tree.w2.restarts, d2.actual.tree.w2.restarts), (0, 1));

  let m3: Traces = itf::from_str(include_str!("supervisor_strategy_temporary_restarts_traces.json")).unwrap();
  let d3 = replay(&m3.bug_temporary_restarts_test).unwrap_err();
  assert_eq!(d3.action, "failS1(DRestart)");
  assert_eq!((d3.model.tree.s1.alive, d3.actual.tree.s1.alive), (true, false));

  let m4: Traces = itf::from_str(include_str!("supervisor_strategy_cascade_skips_children_traces.json")).unwrap();
  let d4 = replay(&m4.bug_cascade_skips_children_test).unwrap_err();
  assert_eq!(d4.action, "failW1Escalate(DRestart)");
  assert_eq!((d4.model.tree.w1.restarts, d4.actual.tree.w1.restarts), (0, 1));

  let m5: Traces = itf::from_str(include_str!("supervisor_strategy_hook_order_swapped_traces.json")).unwrap();
  let d5 = replay(&m5.bug_hook_order_swapped_test).unwrap_err();
  assert_eq!(d5.action, "failS1(DRestart)");
  assert_eq!((d5.model.last.hook_order_ok, d5.actual.last.hook_order_ok), (false, true));
}
