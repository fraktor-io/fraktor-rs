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

//! 1:1 MBT replay of `crates/actor-typed/kernel/specs/interface/typed_pool_router_contract.qnt`
//! (#2626) against pools from `Routers::pool` on the actor system of an
//! `ActorTestKit`: a round robin pool, a random one, and a consistent hashing
//! one that its supervisor resumes.
//!
//! A child of the model is its rank in the order the round robin logic sorts
//! the routees by; `initWith` learns the ranks from the paths the children
//! report when they start. A random or consistent hashing pool chooses its
//! routee by chance or by the hash ring, so the model picks one, and the replay
//! binds the model's rank to the real one the first time a single routee
//! shows it; from then on the two must agree.
//!
//! Each step is checked where the real system shows it:
//!
//! - `send`, `sendStop`, `sendRandom`, `sendStopRandom`, `sendKey`,
//!   `sendStopKey` and `broadcast` are checked at once: the children that took
//!   the message answer with their path. The runs route no message to a stopped
//!   child, so a send waits for one answer.
//! - `burst` sends `BURST` messages to a random pool, and compares the routees
//!   that answered and whether every message was answered.
//! - `failKey` sends a message whose hash key mapping panics; nothing answers.
//! - `childTerminated(child)` and `stoppedChildTerminated` have no sign of
//!   their own: the parent's cell takes the child out of its children inside
//!   the system. They are checked with the next `handleTerminated`.
//! - `handleTerminated` that keeps the pool waits until the "Pool child
//!   stopped" entries reach the model's `stoppedLogs`; one that stops the pool
//!   waits until the pool terminates. Whether the pool stopped is read at
//!   every step from a watcher of the pool, whatever the model expects. A real
//!   pool may handle a `Terminated` while the test still waits for a child's
//!   answer, so an entry may show up before its step; the end of each run
//!   checks that no more entries came than the model's.

use std::{
  collections::{BTreeMap, BTreeSet},
  num::NonZeroU32,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Debug, LogEvent, LogLevel as KernelLogLevel},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  routing::Routers,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

const POOL_SIZE: usize = 3;
const BURST: usize = 60;
const STOPPED_LOG: &str = "Pool child stopped";
const LOG_WAIT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  delivered: Vec<usize>,
  pool_stopped: bool,
  stopped_logs: usize,
  burst_lost: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Cmd {
  Msg,
  Stop,
  Broadcast,
  Keyed,
  StopKeyed,
  Fail,
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Started(ActorPath),
  Ack(ActorPath),
}

/// What a step showed of the pool, the fields of a frame.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  delivered: Vec<usize>,
  pool_stopped: bool,
  stopped_logs: usize,
  burst_lost: bool,
}

impl Observed {
  fn of(frame: &Frame) -> Self {
    Self {
      delivered: frame.delivered.clone(),
      pool_stopped: frame.pool_stopped,
      stopped_logs: frame.stopped_logs,
      burst_lost: frame.burst_lost,
    }
  }
}

#[derive(Debug)]
struct Mismatch {
  step: usize,
  action: String,
  expected: Observed,
  actual: Observed,
}

/// A routee that reports its start and answers every message with its path,
/// and stops after it answered a stop.
fn routee(probe: ActorRef<Event>) -> Behavior<Cmd> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
    let path = ctx.self_ref().path().clone();
    probe.tell(Event::Started(path.clone()));
    let probe = probe.clone();
    Behaviors::receive_message(move |cmd: Cmd| {
      probe.tell(Event::Ack(path.clone()));
      if matches!(cmd, Cmd::Stop | Cmd::StopKeyed) {
        Behaviors::stopped()
      } else {
        Behaviors::same()
      }
    })
  })
}

/// The hash key of a message; the mapping refuses `Fail`.
fn hash_key(cmd: &Cmd) -> String {
  match cmd {
    | Cmd::Keyed | Cmd::StopKeyed => "key".to_owned(),
    | Cmd::Fail => panic!("the mapping refuses Fail"),
    | other => format!("{other:?}"),
  }
}

/// How the replay relates the model's ranks to the real ones.
enum Ranks {
  /// The round robin pool: the ranks are the sort order of both.
  Same,
  /// A random or consistent hashing pool: model rank to real rank, bound as
  /// they show up.
  Bound(BTreeMap<usize, usize>),
}

impl Ranks {
  /// Returns whether the real routees `real` can be the model's `model`, and
  /// binds the one unbound rank of each when only one is left on each side.
  fn relate(&mut self, model: &[usize], real: &[usize]) -> bool {
    let Self::Bound(bound) = self else {
      return model == real;
    };
    let inverse: BTreeMap<usize, usize> = bound.iter().map(|(m, r)| (*r, *m)).collect();
    if model.iter().any(|m| bound.get(m).is_some_and(|r| !real.contains(r)))
      || real.iter().any(|r| inverse.get(r).is_some_and(|m| !model.contains(m)))
    {
      return false;
    }
    let unbound_model: Vec<usize> = model.iter().copied().filter(|m| !bound.contains_key(m)).collect();
    let unbound_real: Vec<usize> = real.iter().copied().filter(|r| !inverse.contains_key(r)).collect();
    if unbound_model.len() != unbound_real.len() {
      return false;
    }
    if let ([m], [r]) = (unbound_model.as_slice(), unbound_real.as_slice()) {
      bound.insert(*m, *r);
    }
    true
  }
}

struct Replay {
  kit: ActorTestKit,
  probe: TestProbe<Event>,
  driver: TestProbe<Event>,
  pool: Option<ActorRef<Cmd>>,
  ranks: BTreeMap<String, usize>,
  stopped_logs: Arc<AtomicUsize>,
  pool_stopped: Arc<AtomicBool>,
}

impl Replay {
  fn new() -> Self {
    let kit = ActorTestKit::new("TypedPoolRouterMbt");
    kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
    let stopped_logs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&stopped_logs);
    let weak = kit.system().classic().downgrade();
    let subscriber = weak.function_ref("pool-log-counter", move |_: Option<&ClassicActorRef>, message: Message| {
      if message
        .downcast_ref::<Debug>()
        .is_some_and(|debug| debug.message().is_some_and(|text| text.starts_with(STOPPED_LOG)))
      {
        counted.fetch_add(1, Ordering::SeqCst);
      }
    });
    kit.system().classic().event_stream().subscribe(Some(subscriber), EventClass::of::<Debug>());
    let probe = kit.create_test_probe::<Event>();
    let driver = kit.create_test_probe::<Event>();
    Self {
      kit,
      probe,
      driver,
      pool: None,
      ranks: BTreeMap::new(),
      stopped_logs,
      pool_stopped: Arc::new(AtomicBool::new(false)),
    }
  }

  fn pool(&self) -> &ActorRef<Cmd> {
    self.pool.as_ref().expect("initWith spawned the pool")
  }

  /// Spawns the pool of `logic`, and learns the ranks of its children.
  fn spawn_pool(&mut self, logic: &str) {
    let router = Routers::pool(POOL_SIZE, routee(self.probe.actor_ref().clone()))
      .with_broadcast_predicate(|cmd| *cmd == Cmd::Broadcast);
    let behavior: Behavior<Cmd> = match logic {
      | "roundRobin" => router.into(),
      | "random" => router.with_random_routing().into(),
      | "hashing" => {
        Behaviors::supervise(router.with_consistent_hashing_routing(NonZeroU32::new(10).unwrap(), hash_key).into())
          .on_failure_any(SupervisorStrategy::resume())
      },
      | other => panic!("unknown routing logic in typed_pool_router trace: {other}"),
    };
    let pool = self.kit.spawn(behavior);
    let mut paths: Vec<ActorPath> = self
      .probe
      .receive_messages(POOL_SIZE)
      .into_iter()
      .map(|event| match event {
        | Event::Started(path) => path,
        | other => panic!("expected the start of a routee, got {other:?}"),
      })
      .collect();
    paths.sort_by_key(ActorPath::to_string_without_address);
    self.ranks = paths.iter().enumerate().map(|(rank, path)| (path.to_string(), rank)).collect();
    self.watch_pool(&pool);
    self.pool = Some(pool);
  }

  /// Spawns an actor that watches the pool and records that it stopped.
  fn watch_pool(&self, pool: &ActorRef<Cmd>) {
    let pool = pool.clone();
    let stopped = Arc::clone(&self.pool_stopped);
    self.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      ctx.watch(&pool);
      let stopped = Arc::clone(&stopped);
      Behaviors::receive_signal(move |_, signal: &Signal| {
        if signal.terminated().is_some() {
          stopped.store(true, Ordering::SeqCst);
        }
        Behaviors::same()
      })
    }));
  }

  fn rank_of(&self, event: Event) -> usize {
    match event {
      | Event::Ack(path) => self.ranks[&path.to_string()],
      | other => panic!("expected an answer of a routee, got {other:?}"),
    }
  }

  fn logs(&self) -> usize {
    self.stopped_logs.load(Ordering::SeqCst)
  }

  fn stopped(&self) -> bool {
    self.pool_stopped.load(Ordering::SeqCst)
  }

  /// Drives the system until `reached` holds, for at most `LOG_WAIT`, and
  /// returns whether it did.
  fn await_reached(&self, reached: impl Fn() -> bool) -> bool {
    panic::catch_unwind(AssertUnwindSafe(|| {
      self.driver.await_assert_within(LOG_WAIT, || assert!(reached(), "the pool has not reached the model's step"));
    }))
    .is_ok()
  }

  fn observed(&self, delivered: Vec<usize>) -> Observed {
    Observed { delivered, pool_stopped: self.stopped(), stopped_logs: self.logs(), burst_lost: false }
  }

  /// Sends `cmd` and returns the rank of the routee that answered it.
  fn route(&self, cmd: Cmd) -> Vec<usize> {
    self.pool().tell(cmd);
    vec![self.rank_of(self.probe.receive_message())]
  }

  /// Takes the action, and returns what the system showed of it.
  fn apply(&mut self, frame: &Frame) -> Observed {
    let action = frame.action.as_str();
    if let Some(logic) = action.strip_prefix("initWith(\"").and_then(|rest| rest.strip_suffix("\")")) {
      self.spawn_pool(logic);
      return self.observed(Vec::new());
    }
    match action {
      | "send" | "sendRandom" => self.observed(self.route(Cmd::Msg)),
      | "sendStop" | "sendStopRandom" => self.observed(self.route(Cmd::Stop)),
      | "sendKey" => self.observed(self.route(Cmd::Keyed)),
      | "sendStopKey" => self.observed(self.route(Cmd::StopKeyed)),
      | "failKey" => {
        self.pool().tell(Cmd::Fail);
        self.probe.expect_no_message();
        self.observed(Vec::new())
      },
      | "burst" => {
        for _ in 0..BURST {
          self.pool().tell(Cmd::Msg);
        }
        let reached: BTreeSet<usize> =
          self.probe.receive_messages(BURST).into_iter().map(|event| self.rank_of(event)).collect();
        self.observed(reached.into_iter().collect())
      },
      | "broadcast" => {
        self.pool().tell(Cmd::Broadcast);
        let mut delivered: Vec<usize> =
          self.probe.receive_messages(frame.delivered.len()).into_iter().map(|event| self.rank_of(event)).collect();
        self.probe.expect_no_message();
        delivered.sort_unstable();
        self.observed(delivered)
      },
      | "stoppedChildTerminated" => self.unobserved(frame),
      | _ if action.starts_with("childTerminated(") => self.unobserved(frame),
      | "handleTerminated" if frame.pool_stopped => {
        self.await_reached(|| self.stopped());
        self.observed(Vec::new())
      },
      | "handleTerminated" => {
        let expected = frame.stopped_logs;
        let logs = if self.await_reached(|| self.logs() >= expected) { expected } else { self.logs() };
        Observed { stopped_logs: logs, ..self.observed(Vec::new()) }
      },
      | other => panic!("unknown action in typed_pool_router trace: {other}"),
    }
  }

  /// A step the system shows only with the next `handleTerminated`.
  fn unobserved(&self, frame: &Frame) -> Observed {
    Observed { stopped_logs: frame.stopped_logs, ..self.observed(Vec::new()) }
  }
}

fn replay(frames: &[Frame]) -> Result<(), Box<Mismatch>> {
  let mut real = Replay::new();
  let mut ranks = match frames.first().map(|frame| frame.action.as_str()) {
    | Some("initWith(\"roundRobin\")") => Ranks::Same,
    | _ => Ranks::Bound(BTreeMap::new()),
  };
  for (step, frame) in frames.iter().enumerate() {
    let actual = real.apply(frame);
    let expected = Observed::of(frame);
    let logs_ok = frame.action != "handleTerminated" || actual.stopped_logs == expected.stopped_logs;
    if !ranks.relate(&expected.delivered, &actual.delivered)
      || actual.pool_stopped != expected.pool_stopped
      || actual.burst_lost != expected.burst_lost
      || !logs_ok
    {
      return Err(Box::new(Mismatch { step, action: frame.action.clone(), expected, actual }));
    }
  }
  let last = frames.last().expect("a run has steps");
  real.probe.expect_no_message();
  if real.logs() != last.stopped_logs {
    return Err(Box::new(Mismatch {
      step: frames.len(),
      action: "end".to_owned(),
      expected: Observed::of(last),
      actual: real.observed(Vec::new()),
    }));
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Frame>> {
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid traces json");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn typed_pool_router_replays_the_runs() {
  for (name, frames) in traces(include_str!("typed_pool_router_traces.json")) {
    if let Err(mismatch) = replay(&frames) {
      panic!("run {name} failed: {mismatch:?}");
    }
  }
}

/// Where a run of a mutant first differs from the real pool, and how the
/// model's state and the real one differ there.
struct Divergence {
  run: &'static str,
  step: usize,
  action: &'static str,
  differs: fn(&Observed, &Observed) -> bool,
}

/// Replays the runs of a mutant, each of which must first differ from the
/// real pool as its divergence names.
fn assert_rejected(json: &str, mutant: &str, divergences: &[Divergence]) {
  let traces = traces(json);
  assert_eq!(
    traces.keys().map(String::as_str).collect::<BTreeSet<_>>(),
    divergences.iter().map(|divergence| divergence.run).collect::<BTreeSet<_>>(),
    "{mutant}: every run of the mutant names its divergence"
  );
  for divergence in divergences {
    let Err(mismatch) = replay(&traces[divergence.run]) else {
      panic!("{mutant} run {} must fail the replay", divergence.run);
    };
    assert_eq!(
      (mismatch.step, mismatch.action.as_str()),
      (divergence.step, divergence.action),
      "{mutant} run {}: {mismatch:?}",
      divergence.run
    );
    assert!(
      (divergence.differs)(&mismatch.expected, &mismatch.actual),
      "{mutant} run {}: {mismatch:?}",
      divergence.run
    );
  }
}

#[test]
fn typed_pool_router_rejects_skipping_on_removal() {
  // keepsRoutingAfterStopTest: after rank 1 stopped, the model that does not
  // step back routes to rank 0; the real pool to rank 2.
  assert_rejected(
    include_str!("typed_pool_router_skips_on_removal_traces.json"),
    "skips_on_removal",
    &[Divergence {
      run: "keepsRoutingAfterStopTest",
      step: 5,
      action: "send",
      differs: |expected, actual| {
        expected == &Observed { delivered: vec![0], pool_stopped: false, stopped_logs: 1, burst_lost: false }
          && actual == &Observed { delivered: vec![2], pool_stopped: false, stopped_logs: 1, burst_lost: false }
      },
    }],
  );
}

#[test]
fn typed_pool_router_rejects_keeping_stopped_routees() {
  // keepsRoutingAfterStopTest: the model that keeps rank 1 as a routee routes
  // to it after it stopped, and the message is lost; the real pool reaches
  // rank 2. randomRoutingTest: the model that keeps the stopped child as a
  // routee loses part of the burst to it; the real pool loses nothing.
  assert_rejected(
    include_str!("typed_pool_router_keeps_stopped_routees_traces.json"),
    "keeps_stopped_routees",
    &[
      Divergence {
        run: "keepsRoutingAfterStopTest",
        step: 5,
        action: "send",
        differs: |expected, actual| {
          expected == &Observed { delivered: vec![], pool_stopped: false, stopped_logs: 1, burst_lost: false }
            && actual == &Observed { delivered: vec![2], pool_stopped: false, stopped_logs: 1, burst_lost: false }
        },
      },
      Divergence {
        run: "randomRoutingTest",
        step: 5,
        action: "burst",
        differs: |expected, actual| {
          expected.burst_lost && !actual.burst_lost && expected.delivered.len() == 2 && actual.delivered.len() == 2
        },
      },
    ],
  );
}

#[test]
fn typed_pool_router_rejects_outliving_the_last_child() {
  // stopsAfterLastChildTest: the model that handles the last `Terminated` like
  // any other logs a third stopped child and keeps the pool; the real pool
  // stops after two entries.
  assert_rejected(
    include_str!("typed_pool_router_outlives_last_child_traces.json"),
    "outlives_last_child",
    &[Divergence {
      run: "stopsAfterLastChildTest",
      step: 9,
      action: "handleTerminated",
      differs: |expected, actual| {
        expected == &Observed { delivered: vec![], pool_stopped: false, stopped_logs: 3, burst_lost: false }
          && actual == &Observed { delivered: vec![], pool_stopped: true, stopped_logs: 2, burst_lost: false }
      },
    }],
  );
}

#[test]
fn typed_pool_router_rejects_keeping_the_key_owner() {
  // hashingKeepsOwnerTest: the model that keeps the key with its stopped owner
  // loses the next message; the real ring moves the key to another routee.
  assert_rejected(
    include_str!("typed_pool_router_keeps_key_owner_traces.json"),
    "keeps_key_owner",
    &[Divergence {
      run: "hashingKeepsOwnerTest",
      step: 6,
      action: "sendKey",
      differs: |expected, actual| expected.delivered.is_empty() && actual.delivered.len() == 1,
    }],
  );
}

#[test]
fn typed_pool_router_rejects_losing_the_logic_on_a_failed_mapping() {
  // hashingResumesAfterFailedMappingTest: the model that loses the routing
  // logic when the mapping fails routes nothing after it; the resumed real
  // pool routes the next message.
  assert_rejected(
    include_str!("typed_pool_router_loses_logic_on_failure_traces.json"),
    "loses_logic_on_failure",
    &[Divergence {
      run: "hashingResumesAfterFailedMappingTest",
      step: 3,
      action: "sendKey",
      differs: |expected, actual| expected.delivered.is_empty() && actual.delivered.len() == 1,
    }],
  );
}
