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

//! Real-path `quint-connect` replay of `specs/interface/from_materializer_contract.qnt`: `fromMaterializer`
//! of `Source`, `Flow` and `Sink` in the island of an actor, whose stream the test starts and finishes.

use std::{
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::SinkValue,
  stage_actor::StreamSupervisor,
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "specs/interface/from_materializer_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("sourceIsCreatedTest", 3),
  ("sourceFactoryFailsTest", 2),
  ("sourceMaterializationFailsTest", 2),
  ("flowIsCreatedTest", 3),
  ("flowFactoryFailsTest", 2),
  ("flowMaterializationFailsTest", 2),
  ("sinkIsCreatedTest", 3),
  ("sinkFactoryFailsTest", 2),
  ("sinkMaterializationFailsTest", 2),
];

const ENDS_ABRUPTLY: &str =
  r#"step 1 StartStage.value: expected {"tag":"AbruptlyStopped"}, got {"tag":"FailedWithCause"}"#;

const SUBSTITUTES_THE_ERROR_OF_THE_VALUE: &str =
  r#"step 1 StartStage.valueError: expected {"tag":"Substituted"}, got {"tag":"OfMaterialization"}"#;

const SUBSTITUTES_THE_ERROR_OF_THE_STREAM: &str =
  r#"step 1 StartStage.streamError: expected {"tag":"Substituted"}, got {"tag":"OfMaterialization"}"#;

const MUTANTS: &[(&str, &str)] = &[
  ("bugSourceFailureEndsAbruptlyTest", ENDS_ABRUPTLY),
  ("bugFlowFailureEndsAbruptlyTest", ENDS_ABRUPTLY),
  ("bugSinkFailureEndsAbruptlyTest", ENDS_ABRUPTLY),
  (
    "bugFailureKeepsUpstreamTest",
    r#"step 1 StartStage.upstream: expected {"tag":"Supplying"}, got {"tag":"Cancelled"}"#,
  ),
  ("bugSourceValueErrorIsSubstitutedTest", SUBSTITUTES_THE_ERROR_OF_THE_VALUE),
  ("bugFlowValueErrorIsSubstitutedTest", SUBSTITUTES_THE_ERROR_OF_THE_VALUE),
  ("bugSinkValueErrorIsSubstitutedTest", SUBSTITUTES_THE_ERROR_OF_THE_VALUE),
  ("bugSourceStreamErrorIsSubstitutedTest", SUBSTITUTES_THE_ERROR_OF_THE_STREAM),
  ("bugFlowStreamErrorIsSubstitutedTest", SUBSTITUTES_THE_ERROR_OF_THE_STREAM),
  (
    "bugFactoryErrorIsSubstitutedTest",
    r#"step 1 StartStage.valueError: expected {"tag":"Substituted"}, got {"tag":"OfFactory"}"#,
  ),
];

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Operator {
  Source,
  Flow,
  Sink,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Creation {
  Created,
  FactoryFails,
  MaterializationFails,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum MatValue {
  Pending,
  Materialized,
  FailedWithCause,
  AbruptlyStopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Upstream {
  NoInput,
  Supplying,
  Exhausted,
  Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Downstream {
  NoOutput,
  Waiting,
  Completed,
  Broke,
}

/// Where the error that a side got was thrown.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Reason {
  NoFailure,
  OfFactory,
  OfMaterialization,
  Substituted,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  operator: Operator,
  creation: Creation,
  value: MatValue,
  upstream: Upstream,
  downstream: Downstream,
  value_error: Reason,
  stream_error: Reason,
}

/// The errors of the user's code. They read the same, so only the instance tells where one was thrown.
struct Errors {
  factory: StreamError,
  materialization: StreamError,
}

impl Errors {
  fn new() -> Self {
    let error = || StreamError::from_message("the user's code failed");
    Self { factory: error(), materialization: error() }
  }

  fn reason_of(&self, received: Option<&StreamError>) -> Reason {
    match received {
      | None => Reason::NoFailure,
      | Some(error) if error.same_instance(&self.factory) => Reason::OfFactory,
      | Some(error) if error.same_instance(&self.materialization) => Reason::OfMaterialization,
      | Some(_) => Reason::Substituted,
    }
  }
}

/// A publisher without elements, which completes when the test says so.
#[derive(Clone)]
struct Input {
  seen: Arc<Mutex<Upstream>>,
  subscriber: Arc<Mutex<Option<Arc<dyn Subscriber<i32>>>>>,
}

impl Input {
  fn new() -> Self {
    Self { seen: Arc::new(Mutex::new(Upstream::Supplying)), subscriber: Arc::default() }
  }

  fn complete(&self) {
    *self.seen.lock().unwrap() = Upstream::Exhausted;
    let subscriber = self.subscriber.lock().unwrap().clone();
    subscriber.expect("a subscriber").on_complete().expect("on_complete");
  }
}

impl Publisher<i32> for Input {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    *self.subscriber.lock().unwrap() = Some(subscriber.clone());
    subscriber.on_subscribe(Arc::new(self.clone()))
  }
}

impl Subscription for Input {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    *self.seen.lock().unwrap() = Upstream::Cancelled;
    Ok(())
  }
}

/// The subscriber at the end of the stream, and the error that it got.
struct Output {
  seen: Mutex<Downstream>,
  error: Mutex<Option<StreamError>>,
}

impl Output {
  fn new() -> Self {
    Self { seen: Mutex::new(Downstream::Waiting), error: Mutex::default() }
  }
}

impl Subscriber<i32> for Output {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    panic!("no publisher emits {element}")
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    *self.error.lock().unwrap() = Some(error);
    *self.seen.lock().unwrap() = Downstream::Broke;
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    *self.seen.lock().unwrap() = Downstream::Completed;
    Ok(())
  }
}

/// A stream with a deferred graph, whose actor takes no turn before `settle`.
struct World {
  operator: Operator,
  creation: Creation,
  system: ActorSystem,
  /// Feeds the outer stream, or the created source.
  input: Input,
  output: Arc<Output>,
  errors: Errors,
  value: SinkValue<()>,
}

impl World {
  fn new(operator: Operator, creation: Creation) -> Self {
    let mut system = ActorSystem::new("FromMaterializer", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let (input, output) = (Input::new(), Arc::new(Output::new()));
    let errors = Errors::new();
    let (of_factory, of_materialization) = (errors.factory.clone(), errors.materialization.clone());
    let refused = move || match creation {
      | Creation::FactoryFails => Err(of_factory.clone()),
      | Creation::Created | Creation::MaterializationFails => Ok(()),
    };
    let mapped = move || {
      if creation == Creation::MaterializationFails {
        panic_any(of_materialization.clone());
      }
    };
    let source = Source::from_publisher(Arc::new(input.clone()));
    let sink = Sink::from_subscriber(output.clone());
    let value = match operator {
      | Operator::Source => Source::from_materializer(move |_, _| {
        refused()?;
        let mapped = mapped.clone();
        Ok(source.clone().map_materialized_value(move |_| mapped()))
      })
      .to(sink)
      .run(&materializer),
      | Operator::Flow => {
        let flow = Flow::from_materializer(move |_, _| {
          refused()?;
          let mapped = mapped.clone();
          Ok(Flow::from_function(|element: i32| element).map_materialized_value(move |_: NotUsed| mapped()))
        });
        source.via_mat(flow, Keep::right).to(sink).run(&materializer)
      },
      | Operator::Sink => {
        let created = Sink::from_materializer(move |_, _| {
          refused()?;
          let mapped = mapped.clone();
          Ok(sink.clone().map_materialized_value(move |_| mapped()))
        });
        source.to_mat(created, Keep::right).run(&materializer)
      },
    };
    Self { operator, creation, system, input, output, errors, value: value.expect("the stream runs") }
  }

  fn settle(&mut self) {
    self.system.run_until_idle();
  }

  fn finish(&mut self) {
    self.input.complete();
    self.settle();
  }

  fn value(&self) -> MatValue {
    match self.value.value() {
      | None => MatValue::Pending,
      | Some(Ok(())) => MatValue::Materialized,
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => MatValue::AbruptlyStopped,
      | Some(Err(_)) => MatValue::FailedWithCause,
    }
  }

  fn observe(&self) -> Observation {
    Observation {
      operator: self.operator,
      creation: self.creation,
      value: self.value(),
      upstream: if self.operator == Operator::Source { Upstream::NoInput } else { *self.input.seen.lock().unwrap() },
      downstream: if self.operator == Operator::Sink {
        Downstream::NoOutput
      } else {
        *self.output.seen.lock().unwrap()
      },
      value_error: self.errors.reason_of(self.value.value().and_then(Result::err).as_ref()),
      stream_error: self.errors.reason_of(self.output.error.lock().unwrap().as_ref()),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct SetupDriver(Option<World>);

impl ReplayDriver for SetupDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.0 = Some(World::new(pick(step, "operator"), pick(step, "creation"))),
      | "StartStage" => self.0.as_mut().expect("a stream").settle(),
      | "FinishStream" => self.0.as_mut().expect("a stream").finish(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observation> {
    Ok(self.0.as_ref().expect("a stream").observe())
  }
}

impl State<SetupDriver> for Observation {
  fn from_driver(driver: &SetupDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SetupDriver {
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
fn from_materializer_replays_all_runs() {
  replay_mbt(SPEC, RUNS, SetupDriver::default);
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn from_materializer_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, SetupDriver::default);
}

/// Starts `operator` with a created graph that panics in `map_materialized_value`.
fn after_a_failed_materialization(operator: Operator) -> Observation {
  let mut world = World::new(operator, Creation::MaterializationFails);
  world.settle();
  world.observe()
}

/// `FromMaterializationSpec.scala:115-125`.
#[test]
fn a_source_that_fails_while_it_is_materialized_keeps_its_cause() {
  let seen = after_a_failed_materialization(Operator::Source);
  assert_eq!((seen.value, seen.downstream), (MatValue::FailedWithCause, Downstream::Broke));
  assert_eq!((seen.value_error, seen.stream_error), (Reason::OfMaterialization, Reason::OfMaterialization));
}

/// `FromMaterializationSpec.scala:215-225`.
#[test]
fn a_flow_that_fails_while_it_is_materialized_keeps_its_cause() {
  let seen = after_a_failed_materialization(Operator::Flow);
  assert_eq!(
    (seen.value, seen.upstream, seen.downstream),
    (MatValue::FailedWithCause, Upstream::Cancelled, Downstream::Broke)
  );
  assert_eq!((seen.value_error, seen.stream_error), (Reason::OfMaterialization, Reason::OfMaterialization));
}

/// `FromMaterializationSpec.scala:311-318`.
#[test]
fn a_sink_that_fails_while_it_is_materialized_keeps_its_cause() {
  let seen = after_a_failed_materialization(Operator::Sink);
  assert_eq!((seen.value, seen.upstream), (MatValue::FailedWithCause, Upstream::Cancelled));
  assert_eq!(seen.value_error, Reason::OfMaterialization);
}
