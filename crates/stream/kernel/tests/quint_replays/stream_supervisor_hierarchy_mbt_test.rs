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

//! Real-path `quint-connect` MBT replay of
//! `specs/interface/stream_supervisor_hierarchy_contract.qnt` against `ActorSystem`,
//! `StreamSupervisor`, `StreamMaterializer`, and `ActorGraphInterpreter`.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
  stage_actor::{StreamSupervisor, StreamSupervisorCommand, StreamSupervisorReply},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use portable_atomic::AtomicBool;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/stream_supervisor_hierarchy_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("spawnAndQueryChildrenTest", 5),
  ("childFailureStopsNotRestartsTest", 4),
  ("stopChildrenAloneTest", 3),
  ("stopChildrenKeepsSupervisorAliveTest", 6),
  ("shutdownPropagatesToChildrenTest", 5),
  ("preSuperviseStopNotifiesUnstartedSlotTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "SiblingSpawnMutant",
    run: "spawnAndQueryChildrenTest",
    edits: &[("liveChildren' = liveChildren + 1,", "liveChildren' = liveChildren,")],
    violates: ("inv_spawn_increases_children", "spawnChild"),
    diverges: "spawnAndQueryChildrenTest step 1 SpawnChild.liveChildren: expected 0, got 1",
  },
  Mutant {
    name: "DefaultStrategyRestartMutant",
    run: "childFailureStopsNotRestartsTest",
    edits: &[(
      "liveChildren' = liveChildren - 1,\n    childFailureCount' = childFailureCount + 1,\n    childRestartCount' = childRestartCount,",
      "liveChildren' = liveChildren,\n    childFailureCount' = childFailureCount + 1,\n    childRestartCount' = childRestartCount + 1,",
    )],
    violates: ("inv_child_failure_stops_not_restarts", "childFails"),
    diverges: "childFailureStopsNotRestartsTest step 2 ChildFails.childRestartCount: expected 1, got 0",
  },
  Mutant {
    name: "DropPreSuperviseMutant",
    run: "preSuperviseStopNotifiesUnstartedSlotTest",
    edits: &[("abruptNotified' = abruptNotified + liveChildren + 1,", "abruptNotified' = abruptNotified + liveChildren,")],
    violates: ("inv_pre_supervise_notifies_abrupt", "preSuperviseStop"),
    diverges: "preSuperviseStopNotifiesUnstartedSlotTest step 2 PreSuperviseStop.abruptNotified: expected 1, got 2",
  },
  Mutant {
    name: "StopChildrenKillsSupervisorMutant",
    run: "stopChildrenAloneTest",
    edits: &[(
      "lastAction' = StopChildren,\n    supervisorAlive' = true,",
      "lastAction' = StopChildren,\n    supervisorAlive' = false,",
    )],
    violates: ("inv_stop_children_keeps_supervisor_alive", "stopChildren"),
    diverges: "stopChildrenAloneTest step 2 StopChildren.supervisorAlive: expected false, got true",
  },
];

struct FailNow;

struct ParentHostActor {
  supervisor_slot: Arc<Mutex<Option<StreamSupervisor>>>,
  have_shut_down: Arc<AtomicBool>,
}

impl Actor for ParentHostActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let supervisor = StreamSupervisor::start_in_context(context, &Attributes::defaults(), self.have_shut_down.clone())
      .map_err(ActorError::custom)?;
    *self.supervisor_slot.lock().expect("supervisor slot") = Some(supervisor);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ProbeActor {
  replies: Arc<Mutex<Vec<StreamSupervisorReply>>>,
}

impl Actor for ProbeActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(reply) = message.downcast_ref::<StreamSupervisorReply>() {
      self.replies.lock().expect("replies").push(reply.clone());
    }
    Ok(())
  }
}

struct FailingChildActor {
  restarts: Arc<AtomicUsize>,
  abrupt_notified: Arc<AtomicUsize>,
}

impl Actor for FailingChildActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<FailNow>().is_some() {
      return Err(ActorError::message("simulated stream child failure"));
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.abrupt_notified.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HierarchyState {
  supervisor_alive: bool,
  have_shut_down: bool,
  live_children: i64,
  child_failure_count: i64,
  child_restart_count: i64,
  abrupt_notified: i64,
  last_spawn_accepted: bool,
}

struct HierarchyHarness {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  materializer: StreamMaterializer,
  probe: ActorRef,
  replies: Arc<Mutex<Vec<StreamSupervisorReply>>>,
  spawned_children: Vec<ActorRef>,
  child_failure_count: i64,
  child_restarts: Arc<AtomicUsize>,
  abrupt_notified: Arc<AtomicUsize>,
  last_spawn_accepted: bool,
  next_child_seq: usize,
}

impl HierarchyHarness {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::new("StreamSupervisorHierarchyMbt", boundary);
    let supervisor_slot: Arc<Mutex<Option<StreamSupervisor>>> = Arc::new(Mutex::new(None));
    let have_shut_down = Arc::new(AtomicBool::new(false));
    let slot_for_parent = supervisor_slot.clone();
    let parent = system.actor_of(Props::new(move || ParentHostActor {
      supervisor_slot: slot_for_parent.clone(),
      have_shut_down: have_shut_down.clone(),
    }));
    let replies = Arc::new(Mutex::new(Vec::new()));
    let probe_replies = replies.clone();
    let probe = system.actor_of(Props::new(move || ProbeActor { replies: probe_replies.clone() }));
    system.run_until_idle();
    let supervisor = supervisor_slot.lock().expect("supervisor slot").clone().expect("non-top-level supervisor");
    assert!(
      supervisor.actor_ref().path().to_string().starts_with(&format!("{}/StreamSupervisor-", parent.path())),
      "StreamSupervisor must be a non-top-level child of {}",
      parent.path()
    );
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    Self {
      system,
      supervisor,
      materializer,
      probe,
      replies,
      spawned_children: Vec::new(),
      child_failure_count: 0,
      child_restarts: Arc::new(AtomicUsize::new(0)),
      abrupt_notified: Arc::new(AtomicUsize::new(0)),
      last_spawn_accepted: true,
      next_child_seq: 0,
    }
  }

  fn query_live_children(&mut self) -> i64 {
    if self.supervisor.actor_ref().is_terminated() {
      return 0;
    }
    self.replies.lock().expect("replies").clear();
    self.supervisor.actor_ref().tell(StreamSupervisorCommand::GetChildren, self.probe.clone());
    self.system.run_until_idle();
    let replies = self.replies.lock().expect("replies");
    assert_eq!(replies.len(), 1, "GetChildren must produce exactly one reply, got {replies:?}");
    match replies.last() {
      | Some(StreamSupervisorReply::Children(children)) => children.len() as i64,
      | other => panic!("GetChildren must reply with StreamSupervisorReply::Children(_), got {other:?}"),
    }
  }

  fn spawn_child(&mut self) {
    let restarts = self.child_restarts.clone();
    let abrupt = self.abrupt_notified.clone();
    let name = format!("flow-child-{}", self.next_child_seq);
    self.next_child_seq += 1;
    let props = Props::new(move || FailingChildActor { restarts: restarts.clone(), abrupt_notified: abrupt.clone() });
    match self.supervisor.actor_of(props, &name) {
      | Ok(child) => {
        self.spawned_children.push(child);
        self.last_spawn_accepted = true;
      },
      | Err(_) => {
        self.last_spawn_accepted = false;
      },
    }
    self.system.run_until_idle();
  }

  fn query_children(&mut self) {
    let _count = self.query_live_children();
  }

  fn child_fails(&mut self) {
    let target = self
      .spawned_children
      .iter()
      .find(|child| !child.is_terminated())
      .cloned()
      .expect("at least one live child to fail");
    target.tell(FailNow, target.no_sender());
    self.system.run_until_idle();
    self.child_failure_count += 1;
  }

  fn stop_children(&mut self) {
    self.replies.lock().expect("replies").clear();
    self.supervisor.actor_ref().tell(StreamSupervisorCommand::StopChildren, self.probe.clone());
    self.system.run_until_idle();
    let replies = self.replies.lock().expect("replies");
    assert!(
      matches!(replies.last(), Some(StreamSupervisorReply::StoppedChildren)),
      "StopChildren must reply with StoppedChildren"
    );
    drop(replies);
  }

  fn shutdown_materializer(&mut self) {
    self.materializer.shutdown();
    self.system.run_until_idle();
  }

  fn pre_supervise_stop(&mut self) {
    let abrupt = self.abrupt_notified.clone();
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    logic.set_post_stop(move || {
      abrupt.fetch_add(1, Ordering::AcqRel);
    });
    let interpreter = GraphInterpreter::new(vec![logic], Vec::new());
    // Queue `SystemMessage::Terminate` on the supervisor without draining yet, then spawn an
    // interpreter so `SystemMessage::Supervise` queues behind `Terminate`. Draining triggers
    // `handle_supervise` -> `abort_unstarted_child` -> `UnstartedInterpreterSlot::drop` ->
    // `tear_down`.
    self.system.stop(self.supervisor.actor_ref());
    let child_ref =
      self.materializer.materialize_interpreter(interpreter, None).expect("child queued behind pending Terminate");
    self.last_spawn_accepted = true;
    self.system.run_until_idle();
    assert!(child_ref.is_terminated(), "aborted unstarted child must be terminated after drain");
  }

  fn spawn_after_shutdown(&mut self) {
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    logic.set_pre_start(|_cx| Ok::<(), StreamError>(()));
    let interpreter = GraphInterpreter::new(vec![logic], Vec::new());
    let spawn_result = self.materializer.materialize_interpreter(interpreter, None);
    self.last_spawn_accepted = spawn_result.is_ok();
    self.system.run_until_idle();
  }

  fn observe(&mut self) -> HierarchyState {
    let live_children = self.query_live_children();
    HierarchyState {
      supervisor_alive: !self.supervisor.actor_ref().is_terminated(),
      have_shut_down: self.materializer.is_shutdown(),
      live_children,
      child_failure_count: self.child_failure_count,
      child_restart_count: self.child_restarts.load(Ordering::Acquire) as i64,
      abrupt_notified: self.abrupt_notified.load(Ordering::Acquire) as i64,
      last_spawn_accepted: self.last_spawn_accepted,
    }
  }
}

#[derive(Default)]
struct HierarchyDriver {
  harness: Option<HierarchyHarness>,
  observed: Option<HierarchyState>,
}

impl ReplayDriver for HierarchyDriver {
  type State = HierarchyState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        let mut h = HierarchyHarness::new();
        self.observed = Some(h.observe());
        self.harness = Some(h);
      },
      | "SpawnChild" => {
        let h = self.harness.as_mut().expect("initialized");
        h.spawn_child();
        self.observed = Some(h.observe());
      },
      | "QueryChildren" => {
        let h = self.harness.as_mut().expect("initialized");
        h.query_children();
        self.observed = Some(h.observe());
      },
      | "ChildFails" => {
        let h = self.harness.as_mut().expect("initialized");
        h.child_fails();
        self.observed = Some(h.observe());
      },
      | "StopChildren" => {
        let h = self.harness.as_mut().expect("initialized");
        h.stop_children();
        self.observed = Some(h.observe());
      },
      | "ShutdownMaterializer" => {
        let h = self.harness.as_mut().expect("initialized");
        h.shutdown_materializer();
        self.observed = Some(h.observe());
      },
      | "PreSuperviseStop" => {
        let h = self.harness.as_mut().expect("initialized");
        h.pre_supervise_stop();
        self.observed = Some(h.observe());
      },
      | "SpawnAfterShutdown" => {
        let h = self.harness.as_mut().expect("initialized");
        h.spawn_after_shutdown();
        self.observed = Some(h.observe());
      },
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone().expect("state observed after every step"))
  }
}

impl State<HierarchyDriver> for HierarchyState {
  fn from_driver(driver: &HierarchyDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for HierarchyDriver {
  type State = HierarchyState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_supervisor_hierarchy_replays_all_runs() {
  replay_mbt(SPEC, RUNS, HierarchyDriver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_supervisor_hierarchy_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, HierarchyDriver::default);
}
