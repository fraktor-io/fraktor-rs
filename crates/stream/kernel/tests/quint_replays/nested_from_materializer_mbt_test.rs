// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-path `quint-connect` replay of `specs/interface/nested_from_materializer_contract.qnt`: a
//! `Sink::from_materializer` inside another one, in the island of an actor that runs when the test says so.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  boundary::CancellingSubscriber,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::{MaybePromise, SinkValue},
  stage_actor::StreamSupervisor,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "specs/interface/nested_from_materializer_contract.qnt";
const CAUSE: &str = "the upstream failed";

const RUNS: &[(&str, usize)] = &[
  ("anEmptyUpstreamTest", 2),
  ("aFailedUpstreamTest", 2),
  ("anUpstreamThatCompletesTest", 3),
  ("anUpstreamThatFailsTest", 3),
];

const MUTANTS: &[(&str, &str)] = &[
  (
    "bugEmptyUpstreamLosesTheInnerSinkTest",
    r#"step 1 StartStream.inner: expected {"tag":"Pending"}, got {"tag":"Materialized"}"#,
  ),
  (
    "bugEmptyUpstreamNeverSettlesTest",
    r#"step 1 StartStream.result: expected {"tag":"Unsettled"}, got {"tag":"Completed"}"#,
  ),
  (
    "bugFailedUpstreamNeverSettlesTest",
    r#"step 1 StartStream.result: expected {"tag":"Unsettled"}, got {"tag":"FailedWithCause"}"#,
  ),
  (
    "bugEndStaysOutsideTest",
    r#"step 2 EndUpstream.result: expected {"tag":"Unsettled"}, got {"tag":"FailedWithCause"}"#,
  ),
];

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Upstream {
  Supplying,
  Exhausted,
  Broken,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum MatValue {
  Pending,
  Materialized,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Outcome {
  Unsettled,
  Completed,
  FailedWithCause,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct Observation {
  upstream: Upstream,
  outer: MatValue,
  inner: MatValue,
  result: Outcome,
}

/// The value of `Sink::seq` inside two calls of `Sink::from_materializer`.
type Nested = SinkValue<SinkValue<SinkValue<Vec<i32>>>>;

fn cause() -> StreamError {
  StreamError::from_message(CAUSE)
}

/// The value inside `value`, once its sink is materialized.
fn created<M: Clone>(value: &SinkValue<M>) -> Option<M> {
  value.value().map(|value| value.expect("the factory creates a sink"))
}

/// A stream into nested sinks, whose actor takes no turn before `settle`.
struct World {
  system: ActorSystem,
  upstream: Upstream,
  /// Ends an upstream that runs.
  end: Option<MaybePromise<i32>>,
  value: Nested,
}

impl World {
  fn new(upstream: Upstream) -> Self {
    let mut system = ActorSystem::new("NestedFromMaterializer", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let sink = Sink::from_materializer(|_, _| Ok(Sink::from_materializer(|_, _| Ok(Sink::<i32, _>::seq()))));
    let (end, value) = match upstream {
      | Upstream::Supplying => {
        let (end, value) = Source::maybe().to_mat(sink, Keep::both).run(&materializer).expect("the stream runs");
        (Some(end), value)
      },
      | Upstream::Exhausted => (None, Source::empty().run_with(&sink, &materializer).expect("the stream runs")),
      | Upstream::Broken => (None, Source::failed(cause()).run_with(&sink, &materializer).expect("the stream runs")),
    };
    Self { system, upstream, end, value }
  }

  fn settle(&mut self) {
    self.system.run_until_idle();
  }

  fn end_upstream(&mut self, upstream: Upstream) {
    let end = self.end.take().expect("an upstream that runs");
    let ended = match upstream {
      | Upstream::Exhausted => end.try_success(None),
      | Upstream::Broken => end.try_failure(cause()),
      | Upstream::Supplying => panic!("Supplying is no end"),
    };
    assert!(ended, "the upstream runs until now");
    self.upstream = upstream;
    self.settle();
  }

  fn observe(&self) -> Observation {
    let seen = |materialized| if materialized { MatValue::Materialized } else { MatValue::Pending };
    let outer = created(&self.value);
    let inner = outer.as_ref().and_then(created);
    let result = match inner.as_ref().and_then(SinkValue::value) {
      | None => Outcome::Unsettled,
      | Some(Ok(elements)) => {
        assert_eq!(elements, Vec::<i32>::new(), "no upstream emits an element");
        Outcome::Completed
      },
      | Some(Err(error)) => {
        assert_eq!(error.to_string(), CAUSE);
        Outcome::FailedWithCause
      },
    };
    Observation { upstream: self.upstream, outer: seen(outer.is_some()), inner: seen(inner.is_some()), result }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct NestedDriver(Option<World>);

impl ReplayDriver for NestedDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.0 = Some(World::new(pick(step, "upstream"))),
      | "StartStream" => self.0.as_mut().expect("a stream").settle(),
      | "EndUpstream" => self.0.as_mut().expect("a stream").end_upstream(pick(step, "upstream")),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observation> {
    Ok(self.0.as_ref().expect("a stream").observe())
  }
}

impl State<NestedDriver> for Observation {
  fn from_driver(driver: &NestedDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for NestedDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn nested_from_materializer_replays_all_runs() {
  replay_mbt(SPEC, RUNS, NestedDriver::default);
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn nested_from_materializer_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, NestedDriver::default);
}

/// `SetupStage.scala:58`: the created sink cancels the upstream of the outer sink, whose outlet is open at first.
#[test]
fn a_created_sink_that_cancels_cancels_the_upstream() {
  let mut system = ActorSystem::new("CancelledFromMaterializer", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  system.run_until_idle();
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let cancelled = Sink::<i32, _>::from_subscriber(Arc::new(CancellingSubscriber::new()));
  let sink = Sink::from_materializer(move |_, _| {
    let cancelled = cancelled.clone();
    Ok(Sink::from_materializer(move |_, _| Ok(cancelled.clone())))
  });
  let (upstream, value) = Source::maybe().to_mat(sink, Keep::both).run(&materializer).expect("the stream runs");
  system.run_until_idle();
  assert!(created(&value).as_ref().and_then(created).is_some(), "both sinks are materialized");
  assert!(upstream.is_none(), "a cancelled `Source.maybe` completes its promise with None");
  drop(system.terminate());
  system.run_until_idle();
}

/// `SeqStage` fails its value when its stage stops with nothing to end it (`Sinks.scala:265-267`).
#[test]
fn an_abrupt_stop_settles_the_innermost_value() {
  let mut world = World::new(Upstream::Supplying);
  world.settle();
  let innermost = created(&world.value).as_ref().and_then(created).expect("both sinks are materialized");
  drop(world.system.terminate());
  world.system.run_until_idle();
  let error = innermost.value().expect("a settled value").expect_err("no upstream has ended");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error}");
}
