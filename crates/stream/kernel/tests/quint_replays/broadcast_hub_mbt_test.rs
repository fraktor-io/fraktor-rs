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

//! Replays `broadcast_hub_internals.qnt` on the stages of a `BroadcastHub`, one message at a time.
//!
//! The hub and each consumer have an interpreter of their own. After every step the replay compares
//! what each downstream has seen, whether the producer was asked, and how many messages wait for each
//! stage.

use std::{
  io::Error,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::broadcast::{BroadcastHub, BroadcastHubSource},
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "../bundle/specs/broadcast_hub_internals.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  asked: bool,
  for_hub: usize,
  for0: usize,
  for1: usize,
  for2: usize,
  got0: Vec<usize>,
  got1: Vec<usize>,
  got2: Vec<usize>,
  end0: String,
  end1: String,
  end2: String,
}

/// What the stage on the other side of a hub or of a consumer has seen.
#[derive(Default)]
struct Seen {
  asked: bool,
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

/// A stage of the hub and its peer: the producer, stage 0, or the downstream of a consumer, stage 1.
struct Island {
  interpreter: GraphInterpreter,
  peer: Peer,
  side: usize,
}

impl Island {
  fn new(stages: Vec<StageLogic>, peer: Peer, side: usize) -> Self {
    let interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { interpreter, peer, side }
  }

  fn start(&mut self) {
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

  fn waiting(&self) -> usize {
    self.interpreter.async_inputs().len()
  }
}

struct Harness {
  hub: Island,
  source: BroadcastHubSource<usize>,
  consumers: Vec<Island>,
}

impl Harness {
  fn new(start_after: usize, buffer: usize) -> Self {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let stage = BroadcastHub::starting_after(start_after, buffer).expect("a valid buffer size");
    let (logic, source) =
      stage.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
    let peer = Peer::default();
    let mut producer = StageLogic::new(vec![], vec![0]);
    producer.set_out_handler(0, Box::new(peer.clone()));
    Self { hub: Island::new(vec![producer, logic], peer, 0), source, consumers: Vec::new() }
  }

  fn consumer(&mut self, who: usize) -> Result<&mut Island, String> {
    self.consumers.get_mut(who).ok_or_else(|| format!("consumer {who} has not joined"))
  }

  fn joins(&mut self) {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (logic, _) =
      self.source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a consumer");
    let peer = Peer::default();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(peer.clone()));
    let mut island = Island::new(vec![logic, downstream], peer, 1);
    island.start();
    self.consumers.push(island);
  }

  fn gives(&mut self, element: usize) -> Result<(), String> {
    self.hub.peer.seen().asked = false;
    let mut pushed = Ok(());
    self.hub.act(|cx| pushed = cx.push(OUT, element))?;
    pushed.map_err(|error| format!("the hub has not asked: {error:?}"))
  }

  fn asks(&mut self, who: usize, count: usize) -> Result<(), String> {
    let consumer = self.consumer(who)?;
    consumer.peer.seen().wanted += count;
    let mut pulled = Ok(());
    consumer.act(|cx| {
      if !cx.has_been_pulled(IN) {
        pulled = cx.pull(IN);
      }
    })?;
    pulled.map_err(|error| format!("consumer {who} cannot ask: {error:?}"))
  }

  fn apply(&mut self, action: &str, who: usize, count: usize) -> Result<(), String> {
    match action {
      | "opened" => *self = Self::new(who, count),
      | "hubStarts" => self.hub.start(),
      | "hubHandles" => self.hub.handle_one()?,
      | "consumerHandles" => self.consumer(who)?.handle_one()?,
      | "producerGives" => self.gives(count)?,
      | "producerCompletes" => self.hub.act(|cx| cx.complete(OUT))?,
      | "producerFails" => self.hub.act(|cx| cx.fail(OUT, StreamError::from_message("failed")))?,
      | "hubIsStopped" => self.hub.interpreter.finish(),
      | "consumerJoins" => self.joins(),
      | "asksFor" => self.asks(who, count)?,
      | "leaves" => self.consumer(who)?.act(|cx| cx.cancel(IN, None))?,
      | _ => return Err(format!("unsupported action: {action}")),
    }
    // An ended producer is not asked any more.
    if matches!(action, "producerCompletes" | "producerFails" | "hubIsStopped") {
      self.hub.peer.seen().asked = false;
    }
    Ok(())
  }

  fn observe(&self) -> Shown {
    let waiting = |who: usize| self.consumers.get(who).map_or(0, Island::waiting);
    let got = |who: usize| self.consumers.get(who).map_or_else(Vec::new, |c| c.peer.seen().got.clone());
    let end = |who: usize| self.consumers.get(who).map_or_else(String::new, |c| c.peer.seen().end.into());
    Shown {
      asked: self.hub.peer.seen().asked,
      for_hub: self.hub.waiting(),
      for0: waiting(0),
      for1: waiting(1),
      for2: waiting(2),
      got0: got(0),
      got1: got(1),
      got2: got(2),
      end0: end(0),
      end1: end(1),
      end2: end(2),
    }
  }
}

impl Driver for Harness {
  type State = Shown;

  fn config() -> Config {
    Config { state: &["shown"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    let action: String = pick(step, "name");
    self.apply(&action, pick(step, "who"), pick(step, "count")).map_err(|reason| Error::other(reason).into())
  }
}

impl State<Harness> for Shown {
  fn from_driver(harness: &Harness) -> QuintResult<Self> {
    Ok(harness.observe())
  }
}

#[test]
fn a_hub_refuses_an_invalid_buffer_size() {
  // `Hub.scala:544-546`.
  for (size, reason) in [
    (0, "Buffer size must be positive"),
    (4096, "Buffer size larger then 4095 is not allowed"),
    (3, "Buffer size must be a power of two"),
  ] {
    let error = BroadcastHub::<u32>::new(size).err().unwrap_or_else(|| panic!("{size} was accepted"));
    assert_eq!(error.to_string(), format!("requirement failed: {reason}"));
  }
  assert!([1, 2, 2048].iter().all(|&size| BroadcastHub::<u32>::new(size).is_ok()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn broadcast_hub_replays_the_runs() {
  let runs: [(&str, usize); 13] = [
    ("everyConsumerGetsEverythingTest", 26),
    ("startsAfterTwoConsumersTest", 14),
    ("wakeupIsNotLostTest", 12),
    ("hubHearsOfHalfABufferTest", 14),
    ("newcomerStartsWhereTheHubWasToldTest", 17),
    ("nextConsumerStartsWhereTheLastStoppedTest", 17),
    ("leavesBeforeItHearsTest", 18),
    ("staysAfterItLeftTest", 9),
    ("completesWithoutConsumersTest", 5),
    ("completesAfterTheLastConsumerTest", 15),
    ("fullHubCompletesLaterTest", 14),
    ("failureReachesEverybodyTest", 14),
    ("stopReachesEverybodyTest", 12),
  ];
  replay_mbt(SPEC, &runs, || Harness::new(0, 1));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn broadcast_hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 12] = [
    ("bugLosesTheWakeupTest", "step 10 hubHandles.for0: expected 0, got 1"),
    ("bugStaysOpenWithoutConsumersTest", "step 3 consumerJoins.end0: expected \"\", got \"completed\""),
    ("bugStaysOpenAfterTheLastConsumerTest", "step 10 consumerJoins.end1: expected \"\", got \"completed\""),
    ("bugReportsEveryReadTest", "step 11 asksFor.forHub: expected 1, got 0"),
    ("bugStartsAtOnceTest", "step 1 hubStarts.asked: expected true, got false"),
    ("bugPassesTheSlowestTest", "step 12 hubHandles.asked: expected true, got false"),
    ("bugStartsAtTheNewestTest", "step 7 asksFor.got0: expected [], got [0]"),
    ("bugKeepsWhatTheLastReadTest", "step 16 asksFor.got1: expected [0], got [1]"),
    ("bugForgetsTheDetachedTest", "step 5 leaves.forHub: expected 0, got 1"),
    ("bugForgetsThePendingTest", "step 3 producerFails.for0: expected 1, got 2"),
    ("bugMarksTheEndWhileFullTest", "step 9 asksFor.end0: expected \"completed\", got \"\""),
    ("bugLosesTheWaitingEndTest", "step 12 asksFor.end0: expected \"\", got \"completed\""),
  ];
  assert_rejects_run_mutants(SPEC, &defects, || Harness::new(0, 1));
}
