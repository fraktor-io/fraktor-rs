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

//! MBT replay of `crates/actor-typed/kernel/specs/interface/typed_children_sweep_contract.qnt`
//! (#2367) against a typed parent of `fraktor-actor-typed-kernel`.
//!
//! The parent starts its typed children in batches, each child stops itself
//! or fails on the test's word, and the test drives the system to rest after
//! each action, then compares the children it sees running and the starts
//! they counted with the run's state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{classic::ClassicActorSystemOps, typed::TypedActorRefOps};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::TestError;
use serde::Deserialize;

const BATCH: usize = 16;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  running: usize,
  starts: usize,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  running: usize,
  starts: usize,
}

#[derive(Clone, Debug)]
struct SpawnBatch;

#[derive(Clone, Debug)]
enum ChildMsg {
  Stop,
  Fail,
}

#[derive(Default)]
struct Shared {
  children: Mutex<Vec<ActorRef<ChildMsg>>>,
  starts: AtomicUsize,
}

fn child(shared: Arc<Shared>) -> Behavior<ChildMsg> {
  Behaviors::setup(move |_context| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    Behaviors::try_receive_message(|message| match message {
      | ChildMsg::Stop => Ok(Behaviors::stopped()),
      | ChildMsg::Fail => Err(ActorError::from(TestError::new("typed child fails"))),
    })
  })
}

fn parent(shared: Arc<Shared>) -> Behavior<SpawnBatch> {
  Behaviors::receive(move |context, _batch: SpawnBatch| {
    for _ in 0..BATCH {
      let started = context.spawn_anonymous(child(Arc::clone(&shared)));
      shared.children.lock().unwrap().push(started);
    }
    Behaviors::same()
  })
}

struct Harness {
  spec: FraktorSpec,
  shared: Arc<Shared>,
  parent: ActorRef<SpawnBatch>,
}

impl Harness {
  fn new() -> Self {
    let mut spec = FraktorSpec::new("TypedChildrenSweepMbt");
    let shared = Arc::new(Shared::default());
    let parent = spec.system_mut().spawn_anonymous(parent(Arc::clone(&shared)), &Props::empty());
    let mut harness = Self { spec, shared, parent };
    harness.spec.system_mut().run_until_idle();
    harness
  }

  fn child(&self, index: &str) -> ActorRef<ChildMsg> {
    let index: usize = index.parse().expect("a child is named by its number");
    self.shared.children.lock().unwrap()[index].clone()
  }

  fn step(&mut self, action: &str) {
    if action == "spawnBatch" {
      self.parent.tell(SpawnBatch);
    } else if let Some(index) = action.strip_prefix("stopChild(").and_then(|rest| rest.strip_suffix(')')) {
      self.child(index).tell(ChildMsg::Stop);
    } else if let Some(index) = action.strip_prefix("failChild(").and_then(|rest| rest.strip_suffix(')')) {
      self.child(index).tell(ChildMsg::Fail);
    } else {
      assert_eq!(action, "init", "unknown action");
    }
    self.spec.system_mut().run_until_idle();
  }

  fn observe(&self) -> Snapshot {
    let running = self
      .shared
      .children
      .lock()
      .unwrap()
      .iter()
      .filter(|started| !started.to_classic().expect("the child runs in a kernel system").is_terminated())
      .count();
    Snapshot { running, starts: self.shared.starts.load(Ordering::SeqCst) }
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
      let expected = Snapshot { running: frame.running, starts: frame.starts };
      if actual != expected {
        harness.spec.terminate();
        return Err(Box::new((name, index, frame.action, expected, actual)));
      }
    }
    harness.spec.terminate();
  }
  Ok(())
}

#[test]
fn typed_children_sweep_replays_the_runs() {
  let json = include_str!("typed_children_sweep_traces.json");
  if let Err(divergence) = replay(json) {
    let (run, step, action, expected, actual) = *divergence;
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn typed_children_sweep_rejects_sweeping_running_children() {
  let json = include_str!("typed_children_sweep_sweeps_running_children_traces.json");
  let divergence = replay(json).expect_err("sweeps_running_children mutant must diverge from the adapter");
  assert_eq!(
    (divergence.0.as_str(), divergence.1, divergence.2.as_str()),
    ("sweepsStoppedChildrenTest", 5, "failChild(2)")
  );
}
