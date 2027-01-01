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

//! Replays `specs/interface/fanout_rejection_contract.qnt` on `Sink::as_publisher(true)` in a running graph, with
//! subscribers that refuse an element or ask from inside `on_subscribe`.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, AbruptTerminationError, NormalShutdownError, StreamError},
  graph_ops::GraphFragment,
  shape::Outlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/fanout_rejection_contract.qnt";
const CACHE: &str = "fanout_rejection_contract";

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("aRefusedBufferedElementStopsTheOthersTest", 7),
  ("theLastSubscriberThatThrowsShutsDownTest", 8),
  ("aRefusedPushStopsEverybodyTest", 8),
  ("aRequestInsideTheSubscriptionIsServedBehindItTest", 6),
];

const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantServesInsideTheSubscriptionTest",
    r#"step 4 Subscribe.seen.2: expected {"early":1,"got":1,"phase":{"tag":"Subscribed"},"threw":false}, got {"early":0,"got":1,"phase":{"tag":"Subscribed"},"threw":false}"#,
  ),
  (
    "mutantRefusalSparesTheOthersTest",
    r#"step 5 Request.seen.1: expected {"early":0,"got":1,"phase":{"tag":"Subscribed"},"threw":false}, got {"early":0,"got":1,"phase":{"tag":"GotStop"},"threw":false}"#,
  ),
  (
    "mutantTheLastRefusalStopsTest",
    r#"step 7 Subscribe.seen.2: expected {"early":0,"got":0,"phase":{"tag":"GotStop"},"threw":false}, got {"early":0,"got":0,"phase":{"tag":"GotShutdown"},"threw":false}"#,
  ),
  (
    "mutantAPushedRefusalIsSilentTest",
    r#"step 5 SenderGives.seen.1: expected {"early":0,"got":0,"phase":{"tag":"Subscribed"},"threw":true}, got {"early":0,"got":0,"phase":{"tag":"GotStop"},"threw":true}"#,
  ),
];

/// What a subscriber does in its callbacks.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Manner {
  #[default]
  Patient,
  AsksAtOnce,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Cancelled,
}

/// The last signal about the subscription.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  Absent,
  Subscribed,
  Left,
  GotStop,
  GotShutdown,
}

/// What one subscriber has seen.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  phase: Phase,
  got: u32,
  threw: bool,
  /// The elements that came while `on_subscribe` was still running.
  early: usize,
}

/// The part of the state of the spec that the sender and the subscribers see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(into = "BTreeMap<String, Value>")]
struct Sights {
  sender: Sender,
  seen: BTreeMap<u8, Seen>,
}

/// A field for each subscriber, so that a divergence names the one that it is about.
impl From<Sights> for BTreeMap<String, Value> {
  fn from(sights: Sights) -> Self {
    let seen = sights.seen.into_iter().map(|(who, seen)| (format!("seen.{who}"), json!(seen)));
    seen.chain([("sender".to_owned(), json!(sights.sender))]).collect()
  }
}

#[derive(Default)]
struct Reader {
  manner: Manner,
  seen: Mutex<Seen>,
  inside_on_subscribe: Mutex<bool>,
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
}

impl Reader {
  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.seen.lock().expect("seen")
  }

  fn subscription(&self) -> Arc<dyn Subscription> {
    self.subscription.lock().expect("subscription").clone().expect("on_subscribe came first")
  }

  fn is_inside_on_subscribe(&self, inside: bool) {
    *self.inside_on_subscribe.lock().expect("on_subscribe") = inside;
  }
}

impl Subscriber<u32> for Reader {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.seen().phase = Phase::Subscribed;
    *self.subscription.lock().expect("subscription") = Some(subscription.clone());
    if self.manner == Manner::AsksAtOnce {
      self.is_inside_on_subscribe(true);
      subscription.request(1)?;
      self.is_inside_on_subscribe(false);
    }
    Ok(())
  }

  fn on_next(&self, element: u32) -> Result<(), StreamError> {
    let mut seen = self.seen();
    if self.manner == Manner::Throws {
      seen.threw = true;
      return Err(StreamError::from_message("the subscriber refuses the element"));
    }
    // Everybody in the runs joins while the first element is still there.
    seen.got += 1;
    assert_eq!(element, seen.got, "the elements come in order");
    seen.early += usize::from(*self.inside_on_subscribe.lock().expect("on_subscribe"));
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
      self.seen().phase = Phase::GotStop;
    } else if error.downcast_ref::<NormalShutdownError>().is_some() {
      self.seen().phase = Phase::GotShutdown;
    } else if error.downcast_ref::<AbruptTerminationError>().is_none() {
      // The test is over when its system stops.
      panic!("no subscriber gets the error `{error}`");
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    panic!("the sender never completes");
  }
}

struct Fanout {
  system: RestingSystem,
  sender: PortUser,
  given: u32,
  publisher: Option<Arc<dyn Publisher<u32>>>,
  readers: [Arc<Reader>; 3],
}

impl Fanout {
  fn new(system: RestingSystem) -> Self {
    Self { system, sender: PortUser::default(), given: 0, publisher: None, readers: Default::default() }
  }

  fn on_this_thread() -> Self {
    Self::new(RestingSystem::on_this_thread())
  }

  fn on_threads() -> Self {
    Self::new(RestingSystem::on_threads())
  }

  fn begin(&mut self) {
    let sent = self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let sink = Sink::as_publisher(true).add_attributes(Attributes::input_buffer(1, 2).expect("sizes"));
    let source = Source::from_graph(GraphFragment::from_stage(sent));
    self.publisher = Some(source.run_with(&sink, &self.system.materializer).expect("a running graph"));
  }

  fn reader(&self, step: &dyn StepView) -> &Arc<Reader> {
    &self.readers[pick::<usize>(step, "who")]
  }
}

impl ReplayDriver for Fanout {
  type State = Sights;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => self.begin(),
      | "Subscribe" => {
        let reader = Arc::new(Reader { manner: pick(step, "manner"), ..Reader::default() });
        self.readers[pick::<usize>(step, "who")] = reader.clone();
        self.publisher.as_ref().expect("a publisher").subscribe(reader).expect("subscribe");
      },
      | "Request" => self.reader(step).subscription().request(1).expect("request"),
      | "Leave" => {
        let reader = self.reader(step);
        reader.seen().phase = Phase::Left;
        reader.subscription().cancel().expect("cancel");
      },
      | "SenderGives" => {
        self.given += 1;
        self.sender.act(Act::Give(self.given));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let sender = if self.sender.sight().output_end.is_some() { Sender::Cancelled } else { Sender::Sending };
    Ok(Sights { sender, seen: (0..).zip(self.readers.iter().map(|reader| *reader.seen())).collect() })
  }
}

impl Driver for Fanout {
  type State = Sights;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Fanout> for Sights {
  fn from_driver(driver: &Fanout) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_rejection_replays_all_runs() {
  replay_mbt(SPEC, RUNS, Fanout::on_this_thread);
  replay_mbt(SPEC, RUNS, Fanout::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_rejection_rejects_broken_traces() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Fanout::on_this_thread);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn fanout_rejection_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, Fanout::on_this_thread);
}

#[test]
fn fanout_rejection_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, Fanout::on_this_thread);
}
