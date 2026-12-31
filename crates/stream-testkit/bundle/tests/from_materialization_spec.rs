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

//! Port of `stream-tests/.../scaladsl/FromMaterializationSpec.scala` (#1888).
//!
//! `Source.empty` is an empty `Source::from_vec`. `Sink.head` and `Sink.fold` are built from their
//! stages as `Sink.scala` builds them, because the DSL has no function for them.
//!
//! A function that throws in `mapMaterializedValue` panics here with its error as the payload. A Scala
//! `Future` boxes a `java.lang.Error`, so the original compares `getCause`; a `StreamError` is not boxed.

extern crate fraktor_actor;

use std::{
  any::Any,
  marker::PhantomData,
  panic::panic_any,
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attribute, Attributes},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    AccumulateStage, SinkStage,
  },
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink};

use super::{restart_streams::Whatever, stream_system::StreamSystem, stream_test_kit_spec::dilated};

const ME: &str = "my-name";

type Mat<M> = Result<M, StreamError>;

/// `MyAttribute` (`FromMaterializationSpec.scala:25-26`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct MyAttribute;

impl Attribute for MyAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// Gives the port of a [`SinkStage`] the element type `T`.
pub(crate) struct SinkOf<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S: SinkStage, T: 'static> GraphStage for SinkOf<S, T> {
  type Shape = Inlet<T>;
  type Mat = S::Mat;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.stage.create_logic_and_materialized_value(in_connections[0], cx)
  }
}

pub(crate) fn sink_of<T: Send + 'static, S: SinkStage>(stage: S) -> Sink<T, S::Mat> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf { stage, _element: PhantomData }))
}

/// `Sink.head` (`Sink.scala:214`).
pub(crate) fn head<T: Send + 'static>() -> Sink<T, SinkValue<T>> {
  sink_of(HeadSink::new())
}

/// `Sink.fold(zero)(Keep.left)`.
fn fold_keep_left<T: Clone + Send + Sync + 'static>(zero: T) -> Sink<i32, SinkValue<T>> {
  let fold = AccumulateStage::fold(zero, |_: &mut T, _: i32| {});
  Flow::from_graph(GraphFlow::from_flow_stage(fold)).to_mat(head(), Keep::right).named("foldSink")
}

/// Polls `poll` until it gives a value, for as long as `futureValue` waits at most.
pub(crate) fn await_some<T>(poll: impl Fn() -> Option<T>) -> T {
  let deadline = Instant::now() + dilated(Duration::from_secs(10));
  loop {
    if let Some(value) = poll() {
      return value;
    }
    assert!(Instant::now() < deadline, "the future did not complete in time");
    sleep(dilated(Duration::from_millis(1)));
  }
}

/// `future.futureValue`, or `future.failed.futureValue` for the error.
pub(crate) fn await_value<M: Clone>(value: &SinkValue<M>) -> Mat<M> {
  await_some(|| value.value())
}

fn empty() -> Source<i32> {
  Source::from_vec(Vec::new())
}

/// `Flow.fromSinkAndSource(Sink.ignore, source)`.
fn emitting<Out: Send + 'static, M: Send + 'static>(source: Source<Out, M>) -> Flow<i32, Out, M> {
  Flow::from_sink_and_source_mat(Sink::ignore(), source, Keep::right)
}

fn boom() -> StreamError {
  StreamError::from_message("boom")
}

/// `source.runWith(Sink.head).futureValue`.
fn first_of<Out: Clone + Send + 'static, M: Send + 'static>(source: &Source<Out, M>) -> Out {
  let mat = StreamSystem::start();
  await_value(&source.run_with(&head(), &mat).expect("the stream runs")).expect("an element")
}

/// `Source.empty.via(flow).runWith(Sink.head).futureValue`.
fn first_through<Out: Clone + Send + 'static, M: Send + 'static>(flow: Flow<i32, Out, M>) -> Out {
  first_of(&empty().via(flow))
}

/// `Source.empty.runWith(sink).flatten.futureValue`.
fn folded<T: Clone + Send + 'static>(sink: &Sink<i32, SinkValue<SinkValue<T>>>) -> T {
  let mat = StreamSystem::start();
  let created = await_value(&empty().run_with(sink, &mat).expect("the stream runs"));
  await_value(&created.expect("the created sink materializes")).expect("a folded value")
}

/// `Source.empty.runWith(sink).flatten.flatten.futureValue`.
fn folded_when_nested<T: Clone + Send + 'static>(sink: &Sink<i32, SinkValue<SinkValue<SinkValue<T>>>>) -> T {
  let mat = StreamSystem::start();
  let outer = await_value(&empty().run_with(sink, &mat).expect("the stream runs"));
  let inner = await_value(&outer.expect("the outer sink materializes"));
  await_value(&inner.expect("the inner sink materializes")).expect("a folded value")
}

/// Runs `source` into `Sink.head` and returns the errors of both materialized values.
fn failures_of<Out: Clone + Send + 'static, M: Clone + Send + 'static>(
  source: Source<Out, SinkValue<M>>,
) -> (StreamError, StreamError) {
  let mat = StreamSystem::start();
  let (materialized, completion) = source.to_mat(head(), Keep::both).run(&mat).expect("the stream runs");
  let materialized = await_value(&materialized).err().expect("a failed materialized value");
  (materialized, await_value(&completion).err().expect("a failed stream"))
}

/// `FromMaterializationSpec.scala:30-36`.
#[test]
fn source_from_materializer_exposes_the_materializer() {
  let source = Source::from_materializer(|mat, _| Ok(Source::single(mat.is_shutdown())));
  assert!(!first_of(&source));
}

/// `FromMaterializationSpec.scala:38-44`.
#[test]
fn source_from_materializer_exposes_the_attributes() {
  let source = Source::from_materializer(|_, attr| Ok(Source::single(attr.attribute_list().to_vec())));
  assert!(!first_of(&source).is_empty());
}

/// `FromMaterializationSpec.scala:46-54`.
#[test]
fn source_from_materializer_propagates_the_materialized_value() {
  let mat = StreamSystem::start();
  let source = Source::from_materializer(|_, _| Ok(Source::<NotUsed, _>::maybe()));
  let (completion, element) = source.to_mat(head(), Keep::both).run(&mat).expect("the stream runs");
  assert!(await_value(&completion).expect("the created source materializes").try_success(Some(NotUsed)));
  assert_eq!(await_value(&element).expect("an element"), NotUsed);
}

/// `FromMaterializationSpec.scala:56-64`.
#[test]
fn source_from_materializer_propagates_attributes() {
  let source = Source::from_materializer(|_, attr| Ok(Source::single(attr.name_lifted()))).named(ME);
  assert_eq!(first_of(&source).as_deref(), Some("setup-my-name"));
}

/// `FromMaterializationSpec.scala:66-76`.
#[test]
fn source_from_materializer_propagates_attributes_when_nested() {
  let source =
    Source::from_materializer(|_, _| Ok(Source::from_materializer(|_, attr| Ok(Source::single(attr.name_lifted())))))
      .named(ME);
  assert_eq!(first_of(&source).as_deref(), Some("setup-my-name-setup"));
}

/// `FromMaterializationSpec.scala:78-88`.
#[test]
fn source_from_materializer_preserves_attributes_of_the_inner_source() {
  let source = Source::from_materializer(|_, _| {
    let inner = Source::from_materializer(|_, attr| Ok(Source::single(attr.get::<MyAttribute>().cloned())));
    Ok(inner.add_attributes(Attributes::from_attribute(MyAttribute)))
  });
  assert_eq!(first_of(&source), Some(MyAttribute));
}

/// `FromMaterializationSpec.scala:90-102`.
#[test]
fn source_from_materializer_gives_priority_to_attributes_of_the_inner_source() {
  let source = Source::from_materializer(|_, _| {
    let inner = Source::from_materializer(|_, attr| Ok(Source::single(attr.get::<Whatever>().cloned())));
    Ok(inner.add_attributes(Attributes::from_attribute(Whatever("inner"))))
  })
  .add_attributes(Attributes::from_attribute(Whatever("outer")));
  assert_eq!(first_of(&source), Some(Whatever("inner")));
}

/// `FromMaterializationSpec.scala:104-113`.
#[test]
fn source_from_materializer_handles_a_factory_failure() {
  let error = boom();
  let thrown = error.clone();
  let source = Source::<i32>::from_materializer(move |_, _| Err(thrown.clone()));
  let (materialized, completion) = failures_of(source);
  assert!(materialized.same_instance(&error), "{materialized}");
  assert!(completion.same_instance(&error), "{completion}");
}

/// `FromMaterializationSpec.scala:115-124`.
#[test]
fn source_from_materializer_handles_a_materialization_failure() {
  let error = boom();
  let thrown = error.clone();
  let source = Source::from_materializer(move |_, _| {
    let thrown = thrown.clone();
    Ok(empty().map_materialized_value(move |_| -> NotUsed { panic_any(thrown.clone()) }))
  });
  let (materialized, completion) = failures_of(source);
  assert!(materialized.same_instance(&error), "{materialized}");
  assert!(completion.same_instance(&error), "{completion}");
}

/// `SetupStage.scala:108`: a failure of the created source reaches downstream.
#[test]
fn source_from_materializer_propagates_a_failure_of_the_created_source() {
  let mat = StreamSystem::start();
  let error = StreamError::from_message("inner-boom");
  let raised = error.clone();
  let source = Source::<i32>::from_materializer(move |_, _| Ok(Source::failed(raised.clone())));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.expect_subscription();
  let failure = probe.expect_error();
  assert!(failure.same_instance(&error), "{failure}");
}

/// `FromMaterializationSpec.scala:130-136`.
#[test]
fn flow_from_materializer_exposes_the_materializer() {
  let flow = Flow::from_materializer(|mat, _| Ok(emitting(Source::single(mat.is_shutdown()))));
  assert!(!first_through(flow));
}

/// `FromMaterializationSpec.scala:138-144`.
#[test]
fn flow_from_materializer_exposes_the_attributes() {
  let flow = Flow::from_materializer(|_, attr| Ok(emitting(Source::single(attr.attribute_list().to_vec()))));
  assert!(!first_through(flow).is_empty());
}

/// `FromMaterializationSpec.scala:146-154`.
#[test]
fn flow_from_materializer_propagates_the_materialized_value() {
  let mat = StreamSystem::start();
  let flow = Flow::from_materializer(|_, _| Ok(emitting(Source::<NotUsed, _>::maybe())));
  let graph = empty().via_mat(flow, Keep::right).to_mat(head(), Keep::both);
  let (completion, element) = graph.run(&mat).expect("the stream runs");
  assert!(await_value(&completion).expect("the created flow materializes").try_success(Some(NotUsed)));
  assert_eq!(await_value(&element).expect("an element"), NotUsed);
}

/// `FromMaterializationSpec.scala:156-164`.
#[test]
fn flow_from_materializer_propagates_attributes() {
  let flow = Flow::from_materializer(|_, attr| Ok(emitting(Source::single(attr.name_lifted())))).named(ME);
  assert_eq!(first_through(flow).as_deref(), Some("setup-my-name"));
}

/// `FromMaterializationSpec.scala:166-176`.
#[test]
fn flow_from_materializer_propagates_attributes_when_nested() {
  let flow = Flow::from_materializer(|_, _| {
    Ok(Flow::from_materializer(|_, attr| Ok(emitting(Source::single(attr.name_lifted())))))
  })
  .named(ME);
  assert_eq!(first_through(flow).as_deref(), Some("setup-my-name-setup"));
}

/// `FromMaterializationSpec.scala:178-188`.
#[test]
fn flow_from_materializer_preserves_attributes_of_the_inner_flow() {
  let flow = Flow::from_materializer(|_, _| {
    let inner = Flow::from_materializer(|_, attr| Ok(emitting(Source::single(attr.get::<MyAttribute>().cloned()))));
    Ok(inner.add_attributes(Attributes::from_attribute(MyAttribute)))
  });
  assert_eq!(first_through(flow), Some(MyAttribute));
}

/// `FromMaterializationSpec.scala:190-202`.
#[test]
fn flow_from_materializer_gives_priority_to_attributes_of_the_inner_flow() {
  let flow = Flow::from_materializer(|_, _| {
    let inner = Flow::from_materializer(|_, attr| Ok(emitting(Source::single(attr.get::<Whatever>().cloned()))));
    Ok(inner.add_attributes(Attributes::from_attribute(Whatever("inner"))))
  })
  .add_attributes(Attributes::from_attribute(Whatever("outer")));
  assert_eq!(first_through(flow), Some(Whatever("inner")));
}

/// `FromMaterializationSpec.scala:204-213`.
#[test]
fn flow_from_materializer_handles_a_factory_failure() {
  let error = boom();
  let thrown = error.clone();
  let flow = Flow::<i32, i32, NotUsed>::from_materializer(move |_, _| Err(thrown.clone()));
  let (materialized, completion) = failures_of(empty().via_mat(flow, Keep::right));
  assert!(materialized.same_instance(&error), "{materialized}");
  assert!(completion.same_instance(&error), "{completion}");
}

/// `FromMaterializationSpec.scala:215-224`.
#[test]
fn flow_from_materializer_handles_a_materialization_failure() {
  let error = boom();
  let thrown = error.clone();
  let flow = Flow::from_materializer(move |_, _| {
    let thrown = thrown.clone();
    Ok(Flow::from_function(|x: i32| x).map_materialized_value(move |_| -> NotUsed { panic_any(thrown.clone()) }))
  });
  let (materialized, completion) = failures_of(empty().via_mat(flow, Keep::right));
  assert!(materialized.same_instance(&error), "{materialized}");
  assert!(completion.same_instance(&error), "{completion}");
}

/// `SetupStage.scala:63-67`: the elements of the outer stream pass through the created flow.
#[test]
fn flow_from_materializer_runs_the_created_flow_and_propagates_its_value() {
  let mat = StreamSystem::start();
  let flow = Flow::from_materializer(|_, attributes| {
    let name = attributes.name_lifted().unwrap_or_default();
    Ok(Flow::from_function(|x: i32| x * 2).map_materialized_value(move |_| name.clone()))
  })
  .named(ME);
  let graph = Source::from_vec(vec![21, 22]).via_mat(flow, Keep::right).to_mat(TestSink::probe(), Keep::both);
  let (value, probe) = graph.run(&mat).expect("the stream runs");
  assert_eq!(probe.request(2).expect_next_n(2), vec![42, 44]);
  probe.expect_complete();
  assert_eq!(await_value(&value).expect("the created flow materializes"), "setup-my-name");
}

/// `FromMaterializationSpec.scala:230-236`.
#[test]
fn sink_from_materializer_exposes_the_materializer() {
  assert!(!folded(&Sink::from_materializer(|mat, _| Ok(fold_keep_left(mat.is_shutdown())))));
}

/// `FromMaterializationSpec.scala:238-244`.
#[test]
fn sink_from_materializer_exposes_the_attributes() {
  let sink = Sink::from_materializer(|_, attr| Ok(fold_keep_left(attr.attribute_list().to_vec())));
  assert!(!folded(&sink).is_empty());
}

/// `FromMaterializationSpec.scala:246-252`.
#[test]
fn sink_from_materializer_propagates_the_materialized_value() {
  assert_eq!(folded(&Sink::from_materializer(|_, _| Ok(fold_keep_left(NotUsed)))), NotUsed);
}

/// `FromMaterializationSpec.scala:254-262`.
#[test]
fn sink_from_materializer_propagates_attributes() {
  let sink = Sink::from_materializer(|_, attr| Ok(fold_keep_left(attr.name_lifted()))).named(ME);
  assert_eq!(folded(&sink).as_deref(), Some("my-name-setup"));
}

/// `FromMaterializationSpec.scala:264-274`.
#[test]
fn sink_from_materializer_propagates_attributes_when_nested() {
  let sink =
    Sink::from_materializer(|_, _| Ok(Sink::from_materializer(|_, attr| Ok(fold_keep_left(attr.name_lifted())))))
      .named(ME);
  assert_eq!(folded_when_nested(&sink).as_deref(), Some("my-name-setup-setup"));
}

/// `FromMaterializationSpec.scala:276-286`.
#[test]
fn sink_from_materializer_preserves_attributes_of_the_inner_sink() {
  let sink = Sink::from_materializer(|_, _| {
    let inner = Sink::from_materializer(|_, attr| Ok(fold_keep_left(attr.get::<MyAttribute>().cloned())));
    Ok(inner.add_attributes(Attributes::from_attribute(MyAttribute)))
  });
  assert_eq!(folded_when_nested(&sink), Some(MyAttribute));
}

/// `FromMaterializationSpec.scala:288-300`.
#[test]
fn sink_from_materializer_gives_priority_to_attributes_of_the_inner_sink() {
  let sink = Sink::from_materializer(|_, _| {
    let inner = Sink::from_materializer(|_, attr| Ok(fold_keep_left(attr.get::<Whatever>().cloned())));
    Ok(inner.add_attributes(Attributes::from_attribute(Whatever("inner"))))
  })
  .add_attributes(Attributes::from_attribute(Whatever("outer")));
  assert_eq!(folded_when_nested(&sink), Some(Whatever("inner")));
}

/// `FromMaterializationSpec.scala:302-309`.
#[test]
fn sink_from_materializer_handles_a_factory_failure() {
  let mat = StreamSystem::start();
  let error = boom();
  let thrown = error.clone();
  let sink = Sink::<i32, NotUsed>::from_materializer(move |_, _| Err(thrown.clone()));
  let value = empty().run_with(&sink, &mat).expect("the stream runs");
  let failure = await_value(&value).expect_err("no sink was created");
  assert!(failure.same_instance(&error), "{failure}");
}

/// `FromMaterializationSpec.scala:311-318`.
#[test]
fn sink_from_materializer_handles_a_materialization_failure() {
  let mat = StreamSystem::start();
  let error = boom();
  let thrown = error.clone();
  let sink = Sink::<i32, _>::from_materializer(move |_, _| {
    let thrown = thrown.clone();
    Ok(Sink::ignore().map_materialized_value(move |_| -> NotUsed { panic_any(thrown.clone()) }))
  });
  let value = empty().run_with(&sink, &mat).expect("the stream runs");
  let failure = await_value(&value).expect_err("no sink was materialized");
  assert!(failure.same_instance(&error), "{failure}");
}

/// `SetupStage.scala:71-85,115-126`: the `try` covers a factory that throws in place of returning its error.
#[test]
fn from_materializer_hands_on_the_error_that_a_factory_throws() {
  let error = boom();
  let thrown = error.clone();
  let source = Source::<i32>::from_materializer(move |_, _| panic_any(thrown.clone()));
  let (materialized, completion) = failures_of(source);
  assert!(materialized.same_instance(&error), "source: {materialized}");
  assert!(completion.same_instance(&error), "source: {completion}");

  let thrown = error.clone();
  let flow = Flow::<i32, i32, NotUsed>::from_materializer(move |_, _| panic_any(thrown.clone()));
  let (materialized, completion) = failures_of(empty().via_mat(flow, Keep::right));
  assert!(materialized.same_instance(&error), "flow: {materialized}");
  assert!(completion.same_instance(&error), "flow: {completion}");

  let mat = StreamSystem::start();
  let thrown = error.clone();
  let sink = Sink::<i32, NotUsed>::from_materializer(move |_, _| panic_any(thrown.clone()));
  let value = empty().run_with(&sink, &mat).expect("the stream runs");
  let failure = await_value(&value).expect_err("no sink was created");
  assert!(failure.same_instance(&error), "sink: {failure}");
}

/// `Sink.scala:167`: the elements of the outer stream reach the created sink.
#[test]
fn sink_from_materializer_attaches_the_created_sink_and_propagates_its_value() {
  let mat = StreamSystem::start();
  let sink = Sink::from_materializer(|_, attributes| {
    let name = attributes.name_lifted().unwrap_or_default();
    Ok(TestSink::probe().map_materialized_value(move |probe| (name.clone(), probe)))
  })
  .named(ME);
  let upstream = TestPublisher::<i32>::probe();
  let value = Source::from_publisher(upstream.clone()).run_with(&sink, &mat).expect("the stream runs");
  upstream.send_next(1);
  let (name, probe) = await_value(&value).expect("the created sink materializes");
  assert_eq!(name, "my-name-setup");
  probe.request(1).expect_next(1);
  upstream.send_complete();
  probe.expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}
