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

//! Replays `merge_hub_internals.qnt` on the stages of a `MergeHub`, one message at a time.
//!
//! The hub and each producer have an interpreter of their own. After every step the replay compares
//! which producers are asked or cancelled, what the consumer has got, and how many messages wait for
//! each stage.

use std::{
  collections::BTreeMap,
  io::Error,
  mem,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::merge::{DrainingControl, MergeHub, MergeHubSink},
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "specs/impl/merge_hub_internals_impl.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  asked_a: bool,
  asked_b: bool,
  asked_c: bool,
  gone_a: bool,
  gone_b: bool,
  gone_c: bool,
  for_hub: usize,
  for_a: usize,
  for_b: usize,
  for_c: usize,
  got: Vec<usize>,
  end: String,
}

/// What the upstream of a producer or the consumer has seen.
#[derive(Default)]
struct Seen {
  asked: bool,
  cancelled: bool,
  wanted: usize,
  got: Vec<usize>,
  end: &'static str,
}

#[derive(Clone, Default)]
struct Peer(Arc<Mutex<Seen>>);

impl Peer {
  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.0.lock().expect("seen")
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.seen().asked = true;
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    let mut seen = self.seen();
    (seen.asked, seen.cancelled) = (false, true);
    Ok(())
  }
}

impl InHandler for Peer {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let mut seen = self.seen();
    seen.got.push(element);
    if seen.wanted > seen.got.len() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.seen().end = "completed";
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.seen().end = "failed";
    Ok(())
  }
}

/// A stage of the hub and its peer: the upstream of a producer, stage 0, or the consumer, stage 1.
struct Island {
  interpreter: GraphInterpreter,
  peer: Peer,
  side: usize,
  started: bool,
}

impl Island {
  fn new(stages: Vec<StageLogic>, peer: Peer, side: usize) -> Self {
    let interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { interpreter, peer, side, started: false }
  }

  fn start(&mut self) {
    self.started = true;
    self.interpreter.init();
    self.interpreter.execute(EVENTS);
  }

  /// Lets the stage handle the message that has waited longest.
  fn handle_one(&mut self) -> Result<(), String> {
    match self.interpreter.run_async_inputs(1, EVENTS) {
      | 1 => Ok(()),
      | count => Err(format!("{count} messages were handled")),
    }
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    self.interpreter.with_stage_context(self.side, action).ok_or("the peer has stopped")?;
    self.interpreter.execute(EVENTS);
    Ok(())
  }

  /// The messages for a stage that has not started are not delivered yet.
  fn waiting(&self) -> usize {
    if self.started {
      self.interpreter.async_inputs().len()
    } else {
      0
    }
  }
}

struct Harness {
  hub: Island,
  sink: MergeHubSink<usize>,
  control: DrainingControl,
  producers: BTreeMap<String, Island>,
}

impl Harness {
  fn new(per_producer: usize, total: usize) -> Self {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let stage = MergeHub::with_max_total_buffer(per_producer, total).expect("a valid buffer size").with_draining();
    let (logic, (sink, control)) =
      stage.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
    let peer = Peer::default();
    let mut consumer = StageLogic::new(vec![0], vec![]);
    consumer.set_in_handler(0, Box::new(peer.clone()));
    Self { hub: Island::new(vec![logic, consumer], peer, 1), sink, control, producers: BTreeMap::new() }
  }

  fn producer(&mut self, who: &str) -> Result<&mut Island, String> {
    self.producers.get_mut(who).ok_or_else(|| format!("producer {who} has not joined"))
  }

  fn joins(&mut self, who: String) {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (logic, _) =
      self.sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a producer");
    let peer = Peer::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(peer.clone()));
    let mut island = Island::new(vec![upstream, logic], peer, 0);
    island.start();
    self.producers.insert(who, island);
  }

  fn gives(&mut self, who: &str, element: usize) -> Result<(), String> {
    let producer = self.producer(who)?;
    if !mem::take(&mut producer.peer.seen().asked) {
      return Err(format!("the hub has not asked {who}"));
    }
    let mut pushed = Ok(());
    producer.act(|cx| pushed = cx.push(OUT, element))?;
    pushed.map_err(|error| format!("{who} cannot give: {error:?}"))
  }

  fn ends(&mut self, who: &str, end: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    let producer = self.producer(who)?;
    producer.act(end)?;
    producer.peer.seen().asked = false;
    Ok(())
  }

  fn asks(&mut self, count: usize) -> Result<(), String> {
    self.hub.peer.seen().wanted += count;
    let mut pulled = Ok(());
    self.hub.act(|cx| {
      if !cx.has_been_pulled(IN) {
        pulled = cx.pull(IN);
      }
    })?;
    pulled.map_err(|error| format!("the consumer cannot ask: {error:?}"))
  }

  fn apply(&mut self, action: &str, who: String, count: usize, limit: usize) -> Result<(), String> {
    match action {
      | "opened" => *self = Self::new(count, limit),
      | "hubStarts" => self.hub.start(),
      | "hubHandles" => self.hub.handle_one()?,
      | "producerHandles" => self.producer(&who)?.handle_one()?,
      | "producerJoins" => self.joins(who),
      | "producerGives" => self.gives(&who, count)?,
      | "producerCompletes" => self.ends(&who, |cx| cx.complete(OUT))?,
      | "producerFails" => self.ends(&who, |cx| cx.fail(OUT, StreamError::from_message("failed")))?,
      | "asksFor" => self.asks(count)?,
      | "consumerLeaves" => self.hub.act(|cx| cx.cancel(IN, None))?,
      | "hubIsStopped" => self.hub.interpreter.finish(),
      | "drainIsCalled" => self.control.drain_and_complete(),
      | _ => return Err(format!("unsupported action: {action}")),
    }
    Ok(())
  }

  fn observe(&self) -> Shown {
    let asked = |who: &str| self.producers.get(who).is_some_and(|producer| producer.peer.seen().asked);
    let gone = |who: &str| self.producers.get(who).is_some_and(|producer| producer.peer.seen().cancelled);
    let waiting = |who: &str| self.producers.get(who).map_or(0, Island::waiting);
    let consumer = self.hub.peer.seen();
    Shown {
      asked_a: asked("a"),
      asked_b: asked("b"),
      asked_c: asked("c"),
      gone_a: gone("a"),
      gone_b: gone("b"),
      gone_c: gone("c"),
      for_hub: self.hub.waiting(),
      for_a: waiting("a"),
      for_b: waiting("b"),
      for_c: waiting("c"),
      got: consumer.got.clone(),
      end: consumer.end.into(),
    }
  }
}

impl ReplayDriver for Harness {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["shown"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action: String = pick(step, "name");
    self
      .apply(&action, pick(step, "who"), pick(step, "count"), pick(step, "limit"))
      .map_err(|reason| Error::other(reason).into())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observe())
  }
}

impl Driver for Harness {
  type State = Shown;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Harness> for Shown {
  fn from_driver(harness: &Harness) -> QuintResult<Self> {
    harness.observe_state()
  }
}

#[test]
fn a_hub_refuses_producers_without_a_buffer() {
  // `Hub.scala:194`.
  for hub in [MergeHub::<u32>::new(0), MergeHub::with_max_total_buffer(0, 1)] {
    let error = hub.err().expect("an empty buffer was accepted");
    assert_eq!(error.to_string(), "requirement failed: Buffer size must be positive");
  }
  assert!(MergeHub::<u32>::new(1).is_ok());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn merge_hub_replays_the_runs() {
  let runs: [(&str, usize); 12] = [
    ("elementsArriveInTheirOrderTest", 10),
    ("sendsBeforeTheHubReadsTest", 7),
    ("portionsOfHalfTheBufferTest", 10),
    ("aWaitingHubIsWokenTest", 10),
    ("anElementWaitsForARequestTest", 9),
    ("aFullHubRefusesNewcomersTest", 11),
    ("producersComeAndGoTest", 9),
    ("aDrainWaitsForItsProducersTest", 13),
    ("aDrainWithoutProducersEndsAtOnceTest", 5),
    ("aDrainReadsWhatWaitsTest", 8),
    ("everybodyIsReleasedTest", 11),
    ("aStoppedHubReleasesEverybodyTest", 11),
  ];
  replay_mbt(SPEC, &runs, || Harness::new(1, 0));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn merge_hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 11] = [
    ("bugForgetsToWaitTest", "step 3 producerJoins.forHub: expected 0, got 1"),
    ("bugAsksAfterRegistrationTest", "step 2 producerJoins.askedA: expected false, got true"),
    ("bugSignalsEveryElementTest", "step 6 asksFor.forA: expected 1, got 0"),
    ("bugAdmitsWhenFullTest", "step 4 producerJoins.askedB: expected true, got false"),
    ("bugAdmitsWhileDrainingTest", "step 8 producerJoins.askedB: expected true, got false"),
    ("bugFailsWithItsProducerTest", "step 4 producerFails.end: expected \"failed\", got \"\""),
    ("bugDropsWhatWaitsTest", "step 5 hubHandles.end: expected \"completed\", got \"\""),
    ("bugCompletesOnlyWhenAskedTest", "step 3 hubHandles.end: expected \"\", got \"completed\""),
    ("bugKeepsTheLeaverTest", "step 7 asksFor.end: expected \"\", got \"completed\""),
    ("bugForgetsThePendingTest", "step 6 consumerLeaves.forB: expected 0, got 1"),
    ("bugForgetsTheConnectedTest", "step 6 consumerLeaves.forA: expected 1, got 2"),
  ];
  assert_rejects_run_mutants(SPEC, &defects, || Harness::new(1, 0));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
#[should_panic(expected = "bugAdmitsWhileDrainingTest step 8 producerJoins.askedB: expected true, got false")]
fn merge_hub_rejects_the_wrong_producer_at_the_same_step() {
  let wrong_field = [("bugAdmitsWhileDrainingTest", "step 8 producerJoins.askedA: expected true, got false")];
  assert_rejects_run_mutants(SPEC, &wrong_field, || Harness::new(1, 0));
}
