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

//! Replays `specs/interface/source_as_subscriber_contract.qnt` on `Source::as_subscriber`, with the island of
//! the consumer on the thread of the test and on the threads of a dispatcher.
//!
//! The publisher and a subscriber without an island act on the thread of the test, as nothing stands between
//! them. No actor runs between two steps, so an island that was materialized starts at `IslandStarts`. What
//! the spec says of the acts of the test themselves (`consumer`, `connected`, `publisher`, `sent`, `others`
//! and `asks`) is not compared.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, SpecViolationError, StreamError},
  graph_ops::GraphFragment,
  shape::Inlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  held_threads::Host,
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
};

const SPEC: &str = "specs/interface/source_as_subscriber_contract.qnt";
const CAUSE: &str = "the publisher failed";
const NO_DEMAND: &str = "spec violation: onNext was signaled from upstream without demand";

const RUNS: &[(&str, usize)] = &[
  ("headOfAPublisherTest", 9),
  ("publisherComesBeforeTheIslandTest", 9),
  ("directSubscriberTest", 10),
  ("completionWaitsForTheBufferTest", 7),
  ("failureReachesTheStageTest", 6),
  ("completesBeforeTheIslandTest", 5),
  ("failsBeforeTheIslandTest", 6),
  ("endsWithoutSubscribingTest", 4),
  ("failsADirectSubscriberWithoutSubscribingTest", 3),
  ("elementBeforeTheIslandTest", 5),
  ("elementBeforeThePublisherTest", 4),
  ("stageLeavesBeforeThePublisherTest", 5),
  ("stageLeavesAnEarlyPublisherTest", 5),
  ("otherPublisherIsRefusedTest", 7),
  ("shutdownFailsTheStageTest", 7),
  ("shutdownWithoutAPublisherTest", 4),
  ("demandInTheHandshakeTest", 5),
  ("emptyDemandInTheHandshakeTest", 3),
  ("emptyDemandTest", 4),
  ("leavesInTheHandshakeTest", 3),
  ("completesInTheHandshakeTest", 3),
  ("failsInTheHandshakeTest", 3),
  ("directSubscriberLeavesTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugIslandForgetsAnEarlyPublisher",
    run: "stageLeavesAnEarlyPublisherTest",
    edits: &[("{ ...s, connected: true, requested: 1 }", "{ ...s, connected: true }")],
    violates: ("demandReachesThePublisher", "islandStarts"),
    diverges: "stageLeavesAnEarlyPublisherTest step 3 IslandStarts.requested: expected 0, got 1",
  },
  Mutant {
    name: "BugIslandForgetsALatePublisher",
    run: "shutdownFailsTheStageTest",
    edits: &[("publisher: Subscribed, requested: s.requested + 1 }", "publisher: Subscribed }")],
    violates: ("demandReachesThePublisher", "publisherSubscribes"),
    diverges: "shutdownFailsTheStageTest step 3 PublisherSubscribes.requested: expected 0, got 1",
  },
  Mutant {
    name: "BugEarlyEndIsLost",
    run: "completesBeforeTheIslandTest",
    edits: &[("{ ...s, connected: true, outcome: end }", "{ ...s, connected: true }")],
    violates: ("everyEndArrives", "islandStarts"),
    diverges: r#"completesBeforeTheIslandTest step 4 IslandStarts.outcome: expected {"tag":"Open"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugLeaverKeepsThePublisher",
    run: "directSubscriberLeavesTest",
    edits: &[("cancelled: s.publisher == Subscribed }", "cancelled: false }")],
    violates: ("cancellationReachesThePublisher", "consumerLeaves"),
    diverges: "directSubscriberLeavesTest step 3 ConsumerLeaves.cancelled: expected false, got true",
  },
  Mutant {
    name: "BugSecondPublisherStays",
    run: "otherPublisherIsRefusedTest",
    edits: &[(", refusals: s.refusals + 1 }", " }")],
    violates: ("onlyOnePublisherStays", "otherPublisherSubscribes"),
    diverges: "otherPublisherIsRefusedTest step 3 OtherPublisherSubscribes.refusals: expected 0, got 1",
  },
  Mutant {
    name: "BugDemandPassesInTheHandshake",
    run: "demandInTheHandshakeTest",
    edits: &[(
      "asks: 1, requested: 1, requestedInHandshake: false }",
      "asks: 1, requested: 1, requestedInHandshake: true }",
    )],
    violates: ("demandWaitsForTheHandshake", "publisherSubscribes"),
    diverges: "demandInTheHandshakeTest step 2 PublisherSubscribes.requestedInHandshake: expected true, got false",
  },
  Mutant {
    name: "BugEarlyElementGoesUnnoticed",
    run: "elementBeforeTheIslandTest",
    edits: &[("{ ...s, complained: true, ", "{ ...s, ")],
    violates: ("publisherHearsOfAnEarlyElement", "publisherSendsTooEarly"),
    diverges: "elementBeforeTheIslandTest step 3 PublisherSendsTooEarly.complained: expected false, got true",
  },
  Mutant {
    name: "BugElementArrivesTwice",
    run: "directSubscriberTest",
    edits: &[(
      "if (s.consumer == Direct) { ...s, sent: s.sent + 1, got: s.got + 1 }",
      "if (s.consumer == Direct) { ...s, sent: s.sent + 1, got: s.got + 2 }",
    )],
    violates: ("everyElementArrives", "publisherSends"),
    diverges: "directSubscriberTest step 4 PublisherSends.got: expected 2, got 1",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Consumer {
  Stage,
  Direct,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Handshake {
  Calm,
  Asks,
  AsksForNothing,
  Leaves,
  PublisherCompletes,
  PublisherFails,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Reason {
  Cause,
  AbruptTermination,
  NoDemand,
  NonPositiveDemand,
}

impl Reason {
  fn of(error: &StreamError) -> Self {
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      return Self::AbruptTermination;
    }
    match error.downcast_ref::<SpecViolationError>() {
      | Some(violation) if *violation == SpecViolationError::non_positive_request() => Self::NonPositiveDemand,
      | Some(violation) => {
        assert_eq!(violation.to_string(), NO_DEMAND, "the spec has no such reason");
        Self::NoDemand
      },
      | None => {
        assert_eq!(error.to_string(), CAUSE, "the spec has no such reason");
        Self::Cause
      },
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Open,
  Left,
  Completed,
  Failed(Reason),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  requested: i64,
  requested_in_handshake: bool,
  cancelled: bool,
  complained: bool,
  refusals: usize,
  got: usize,
  outcome: Outcome,
}

/// What a publisher sees of its subscription.
#[derive(Default)]
struct Upstream {
  requested: i64,
  requested_in_handshake: bool,
  cancelled: bool,
}

/// The subscription of a publisher. `direct` tells whether the subscriber still handles `on_subscribe`.
#[derive(Clone, Default)]
struct Offered {
  seen: Arc<Mutex<Upstream>>,
  direct: DirectConsumer,
}

impl Offered {
  fn seen(&self) -> MutexGuard<'_, Upstream> {
    self.seen.lock().expect("upstream")
  }
}

impl Subscription for Offered {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    let in_handshake = self.direct.sight().in_handshake;
    let mut seen = self.seen();
    seen.requested += n;
    seen.requested_in_handshake |= in_handshake;
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.seen().cancelled = true;
    Ok(())
  }
}

#[derive(Default)]
struct DirectSight {
  handshake: Option<Handshake>,
  in_handshake: bool,
  source: Option<Arc<dyn Subscriber<u32>>>,
  subscription: Option<Arc<dyn Subscription>>,
  got: usize,
  end: Option<Outcome>,
}

/// A subscriber that `Sink::from_subscriber` puts next to the source.
#[derive(Clone, Default)]
struct DirectConsumer(Arc<Mutex<DirectSight>>);

impl DirectConsumer {
  fn sight(&self) -> MutexGuard<'_, DirectSight> {
    self.0.lock().expect("sight")
  }

  fn subscription(&self) -> Arc<dyn Subscription> {
    self.sight().subscription.clone().expect("the source has a publisher")
  }

  fn leave(&self) -> Result<(), StreamError> {
    let subscription = self.subscription();
    self.sight().end = Some(Outcome::Left);
    subscription.cancel()
  }

  fn finish(&self, end: Outcome) {
    let mut sight = self.sight();
    assert!(!sight.in_handshake || sight.end.is_none(), "one end");
    assert_eq!(sight.end.replace(end), None, "one end");
  }
}

impl Subscriber<u32> for DirectConsumer {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let (handshake, source) = {
      let mut sight = self.sight();
      assert!(sight.subscription.replace(subscription.clone()).is_none(), "one subscription");
      sight.in_handshake = true;
      (sight.handshake, sight.source.clone())
    };
    // Without a handshake, nobody has subscribed the source, and it ends the stream on its own.
    let source = || source.expect("the source is materialized");
    let done = match handshake {
      | None | Some(Handshake::Calm) => Ok(()),
      | Some(Handshake::Asks) => subscription.request(1),
      | Some(Handshake::AsksForNothing) => subscription.request(0),
      | Some(Handshake::Leaves) => self.leave(),
      | Some(Handshake::PublisherCompletes) => source().on_complete(),
      | Some(Handshake::PublisherFails) => source().on_error(StreamError::from_message(CAUSE)),
    };
    let mut sight = self.sight();
    sight.in_handshake = false;
    if matches!(handshake, Some(Handshake::PublisherCompletes | Handshake::PublisherFails)) {
      assert_eq!(sight.end, None, "an end waits for the handshake");
    }
    done
  }

  fn on_next(&self, element: u32) -> Result<(), StreamError> {
    let mut sight = self.sight();
    sight.got += 1;
    assert_eq!(usize::try_from(element), Ok(sight.got), "the elements come in their order");
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.finish(Outcome::Failed(Reason::of(&error)));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.finish(Outcome::Completed);
    Ok(())
  }
}

struct Bench {
  host: Host,
  consumer: Consumer,
  /// Nothing runs the actors before the step that starts the island.
  started: bool,
  source: Option<Arc<dyn Subscriber<u32>>>,
  stage: PortUser,
  direct: DirectConsumer,
  publisher: Offered,
  others: Vec<Offered>,
  sent: u32,
  complained: bool,
}

impl Bench {
  fn on(host: Host) -> Self {
    let direct = DirectConsumer::default();
    Self {
      host,
      consumer: Consumer::Stage,
      started: false,
      source: None,
      stage: PortUser::default(),
      publisher: Offered { seen: Arc::default(), direct: direct.clone() },
      direct,
      others: Vec::new(),
      sent: 0,
      complained: false,
    }
  }

  fn on_this_thread() -> Self {
    Self::on(Host::on_this_thread())
  }

  fn on_threads() -> Self {
    Self::on(Host::on_threads())
  }

  fn source(&self) -> &dyn Subscriber<u32> {
    self.source.as_deref().expect("the source is materialized")
  }

  fn materialize(&mut self, consumer: Consumer) {
    self.consumer = consumer;
    let sink = match consumer {
      | Consumer::Stage => {
        let stage = self.stage.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
        Sink::from_graph(GraphFragment::from_stage(stage))
      },
      | Consumer::Direct => Sink::from_subscriber(Arc::new(self.direct.clone())),
    };
    let one_slot = Attributes::input_buffer(1, 1).expect("a buffer of one element");
    let graph = Source::as_subscriber().to(sink).with_attributes(one_slot);
    let source = graph.run(self.host.materializer()).expect("a running stream");
    self.direct.sight().source = Some(source.clone());
    self.source = Some(source);
    if matches!(consumer, Consumer::Stage) {
      self.host.assert_start_waits();
    }
  }

  fn send(&mut self) {
    // A publisher that was cancelled may send once more. Nobody gets that element.
    let sent = self.source().on_next(self.sent + 1);
    if let Err(error) = &sent {
      assert_eq!(Reason::of(error), Reason::NoDemand, "the source objects to nothing else");
    }
    self.complained |= sent.is_err();
    if sent.is_ok() && !self.publisher.seen().cancelled {
      self.sent += 1;
    }
  }

  fn apply(&mut self, step: &dyn StepView) -> Result<(), StreamError> {
    let direct = matches!(self.consumer, Consumer::Direct);
    match step.action_taken() {
      | "Init" | "Idle" => {},
      | "Materialize" => self.materialize(pick(step, "consumer")),
      | "IslandStarts" => self.started = true,
      | "PublisherSubscribes" => {
        self.direct.sight().handshake = Some(pick(step, "handshake"));
        self.source().on_subscribe(Arc::new(self.publisher.clone()))?;
      },
      | "OtherPublisherSubscribes" => {
        let other = Offered::default();
        self.others.push(other.clone());
        self.source().on_subscribe(Arc::new(other))?;
      },
      | "PublisherSends" | "PublisherSendsTooEarly" => self.send(),
      | "PublisherEnds" => match pick(step, "outcome") {
        | Outcome::Completed => self.source().on_complete()?,
        | Outcome::Failed(Reason::Cause) => self.source().on_error(StreamError::from_message(CAUSE))?,
        | end => panic!("a publisher does not end with {end:?}"),
      },
      | "ConsumerAsks" if direct => self.direct.subscription().request(1)?,
      | "ConsumerAsks" => self.stage.act(Act::Ask),
      | "ConsumerAsksForNothing" => self.direct.subscription().request(0)?,
      | "ConsumerLeaves" if direct => self.direct.leave()?,
      | "ConsumerLeaves" => self.stage.act(Act::CancelWithoutCause),
      | "ShutDown" => self.host.materializer().shutdown(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    if self.started {
      self.host.run_actors();
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    let (got, outcome) = match self.consumer {
      | Consumer::Direct => {
        let sight = self.direct.sight();
        (sight.got, sight.end.unwrap_or(Outcome::Open))
      },
      | Consumer::Stage => {
        let sight = self.stage.sight();
        assert_eq!(usize::try_from(sight.last), Ok(sight.got), "the elements come in their order");
        let outcome = match (sight.input_end, &sight.failure) {
          | (None, _) => Outcome::Open,
          | (Some("completed"), _) => Outcome::Completed,
          | (Some("failed"), Some(error)) => Outcome::Failed(Reason::of(error)),
          | (Some(_), _) => Outcome::Left,
        };
        (sight.got, outcome)
      },
    };
    let publisher = self.publisher.seen();
    Seen {
      requested: publisher.requested,
      requested_in_handshake: publisher.requested_in_handshake,
      cancelled: publisher.cancelled,
      complained: self.complained,
      refusals: self.others.iter().filter(|other| other.seen().cancelled).count(),
      got,
      outcome,
    }
  }
}

impl ReplayDriver for Bench {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    Ok(self.apply(step)?)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for Bench {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Bench> for Seen {
  fn from_driver(driver: &Bench) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_as_subscriber_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Bench::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_as_subscriber_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Bench::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn source_as_subscriber_follows_the_cached_runs() {
  replay_cached_runs("source_as_subscriber_contract", RUNS, Bench::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_as_subscriber_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Bench::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_as_subscriber_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, Bench::on_threads);
}
