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

//! Replays the named runs of `specs/router_management.qnt` on real round-robin
//! pool routers, covering duplicate routees during `AdjustPoolSize` shrink
//! (Pekko v2.0.0 `RoutedActorCell.scala:82-89, 101-112, 206-214`, #146).

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, PoolKind, Props,
    RouterConfig, Terminated,
  },
  message::Message,
  routing::{AddRoutee, AdjustPoolSize, GetRoutees, Routee, Routees},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ObservedPool {
  routees: Vec<String>,
  stopped: BTreeSet<String>,
  head_alive: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  pool: ObservedPool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  duplicate_child_shrink_test: Vec<Step>,
  single_duplicated_child_shrink_test: Vec<Step>,
  duplicate_external_shrink_test: Vec<Step>,
  shrink_clamp_to_one_test: Vec<Step>,
  positional_keep_prefix_test: Vec<Step>,
  stop_external_routee_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ObservedPool,
  actual: ObservedPool,
}

struct TrackedActor {
  stopped_paths: Arc<Mutex<BTreeSet<String>>>,
}

impl Actor for TrackedActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stopped_paths.lock().unwrap().insert(context.self_ref().path().to_string());
    Ok(())
  }
}

struct HeadWatcher {
  target: ActorRef,
  head_alive: Arc<AtomicBool>,
}

impl Actor for HeadWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if terminated.target() == &self.target {
        self.head_alive.store(false, Ordering::SeqCst);
      }
    }
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  router: ActorRef,
  dead_letters: ActorRef,
  stopped_paths: Arc<Mutex<BTreeSet<String>>>,
  head_alive: Arc<AtomicBool>,
  by_label: BTreeMap<String, Routee>,
  label_by_path: BTreeMap<String, String>,
}

impl Harness {
  fn start(name: &str, initial_count: usize) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let stopped_paths = Arc::new(Mutex::new(BTreeSet::new()));
    let head_alive = Arc::new(AtomicBool::new(true));

    let external = system.actor_of(Props::new({
      let stopped_paths = Arc::clone(&stopped_paths);
      move || TrackedActor { stopped_paths: Arc::clone(&stopped_paths) }
    }));

    let router = system.actor_of(
      Props::new({
        let stopped_paths = Arc::clone(&stopped_paths);
        move || TrackedActor { stopped_paths: Arc::clone(&stopped_paths) }
      })
      .with_router(RouterConfig::new(PoolKind::RoundRobin, initial_count)),
    );

    let _watcher = system.actor_of(Props::new({
      let target = router.clone();
      let head_alive = Arc::clone(&head_alive);
      move || HeadWatcher { target: target.clone(), head_alive: Arc::clone(&head_alive) }
    }));

    let dead_letters = system.dead_letters();
    let initial = query_routees(&mut system, &router);
    assert_eq!(initial.len(), initial_count);

    let mut by_label = BTreeMap::new();
    let mut label_by_path = BTreeMap::new();
    let child_labels = ["A", "B"];
    for (routee, label) in initial.into_iter().zip(child_labels) {
      let path = routee_path(&routee);
      label_by_path.insert(path, label.to_string());
      by_label.insert(label.to_string(), routee);
    }
    label_by_path.insert(external.path().to_string(), "E".to_string());
    by_label.insert("E".to_string(), Routee::ActorRef(external));

    Self { system, router, dead_letters, stopped_paths, head_alive, by_label, label_by_path }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "initPair" | "initSingle" | "initPositional" | "initStopExternal" => {},
      | "addA" => self.add_routee("A"),
      | "addB" => self.add_routee("B"),
      | "addExternal" => self.add_routee("E"),
      | "shrinkOne" => self.router.tell(AdjustPoolSize::new(-1), self.dead_letters.clone()),
      | "shrinkTen" => self.router.tell(AdjustPoolSize::new(-10), self.dead_letters.clone()),
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.system.run_until_idle();
  }

  fn add_routee(&self, label: &str) {
    let routee = self.by_label.get(label).unwrap_or_else(|| panic!("unknown routee label: {label}")).clone();
    self.router.tell(AddRoutee::new(routee), self.dead_letters.clone());
  }

  fn observe(&mut self) -> ObservedPool {
    let head_alive = self.head_alive.load(Ordering::SeqCst);
    let routees = if head_alive {
      query_routees(&mut self.system, &self.router)
        .into_iter()
        .map(|routee| {
          let path = routee_path(&routee);
          self.label_by_path.get(&path).cloned().unwrap_or_else(|| panic!("untracked routee path: {path}"))
        })
        .collect()
    } else {
      Vec::new()
    };
    let stopped = self
      .stopped_paths
      .lock()
      .unwrap()
      .iter()
      .map(|path| self.label_by_path.get(path).cloned().unwrap_or_else(|| panic!("untracked stopped path: {path}")))
      .collect();
    ObservedPool { routees, stopped, head_alive }
  }
}

fn routee_path(routee: &Routee) -> String {
  match routee {
    | Routee::ActorRef(actor) => actor.path().to_string(),
    | other => panic!("expected ActorRef routee, got {other:?}"),
  }
}

fn query_routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<Routee> {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(1));
  ask.try_await_result(timeout).unwrap().downcast_ref::<Routees>().unwrap().routees().to_vec()
}

fn replay(name: &str, steps: Vec<Step>) -> Result<(), Box<Difference>> {
  assert!(!steps.is_empty(), "empty trace for {name}");
  let initial_count = steps[0].pool.routees.len();
  let mut harness = Harness::start(name, initial_count);
  for step in steps {
    harness.apply(&step.action);
    let actual = harness.observe();
    if actual != step.pool {
      return Err(Box::new(Difference { action: step.action, model: step.pool, actual }));
    }
  }
  Ok(())
}

fn parse_traces(json: &str) -> Traces {
  itf::from_str(json).expect("valid router_management ITF trace JSON")
}

#[test]
fn router_management_replays_positive_duplicate_shrink_traces() {
  let traces = parse_traces(include_str!("router_management_traces.json"));
  replay("DuplicateChildShrinkMbt", traces.duplicate_child_shrink_test).expect("duplicateChildShrinkTest must match");
  replay("SingleDuplicatedChildShrinkMbt", traces.single_duplicated_child_shrink_test)
    .expect("singleDuplicatedChildShrinkTest must match");
  replay("DuplicateExternalShrinkMbt", traces.duplicate_external_shrink_test)
    .expect("duplicateExternalShrinkTest must match");
  replay("ShrinkClampToOneMbt", traces.shrink_clamp_to_one_test).expect("shrinkClampToOneTest must match");
}

#[test]
fn router_management_rejects_positional_keep_prefix_shrink() {
  let traces = parse_traces(include_str!("router_management_positional_keep_prefix_traces.json"));
  let diff = replay("PositionalKeepPrefixMutant", traces.positional_keep_prefix_test)
    .expect_err("fixed runtime must reject the pre-#146 positional shrink mutant");
  assert_eq!(diff.action, "shrinkOne");
  assert_eq!(diff.model.routees, vec!["A".to_string(), "B".to_string()]);
  assert_eq!(diff.actual.routees, vec!["B".to_string()]);
  assert!(diff.model.stopped.is_empty());
  assert_eq!(diff.actual.stopped, BTreeSet::from(["A".to_string()]));
}

#[test]
fn router_management_rejects_stopping_external_routee() {
  let traces = parse_traces(include_str!("router_management_stop_external_routee_traces.json"));
  let diff = replay("StopExternalRouteeMutant", traces.stop_external_routee_test)
    .expect_err("fixed runtime must reject stopping an abandoned external routee");
  assert_eq!(diff.action, "shrinkOne");
  assert_eq!(diff.model.stopped, BTreeSet::from(["E".to_string()]));
  assert!(diff.actual.stopped.is_empty());
}
