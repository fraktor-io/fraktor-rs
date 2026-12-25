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

extern crate fraktor_actor;

use std::{sync::Arc, thread};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::CancellingSubscriber,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  operators::basic_sources_sinks::SinkValue,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink};

use super::stream_system::StreamSystem;

const ME: &str = "my-name";

fn name_of(attributes: &Attributes) -> String {
  attributes.name_lifted().unwrap_or_default()
}

/// The outcome of `value` after every stage of `mat` stopped.
fn outcome<M: Clone>(mat: &StreamSystem, value: &SinkValue<M>) -> Result<M, StreamError> {
  StreamTestKit::assert_all_stages_stopped(mat, || ());
  value.value().expect("a stopped stage completes its materialized value")
}

/// `FromMaterializationSpec.scala:30-44,56-64`.
#[test]
fn source_from_materializer_exposes_the_materializer_and_the_attributes() {
  let mat = StreamSystem::start();
  let source = Source::from_materializer(|materializer, attributes| {
    let supervised = materializer.supervisor().is_some();
    Ok(Source::single((supervised, name_of(attributes))))
  })
  .add_attributes(Attributes::name(ME));

  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_next((true, String::from("setup-my-name"))).expect_complete();
}

/// `FromMaterializationSpec.scala:46-54`.
#[test]
fn source_from_materializer_propagates_the_materialized_value() {
  let mat = StreamSystem::start();
  let source =
    Source::from_materializer(|_, _| Ok(Source::<i32>::from_vec(Vec::new()).map_materialized_value(|_| "value")));
  let value = source
    .to_mat(Sink::from_subscriber(Arc::new(CancellingSubscriber::new())), Keep::left)
    .run(&mat)
    .expect("the stream runs");
  assert_eq!(outcome(&mat, &value).expect("the created source materializes"), "value");
}

/// `FromMaterializationSpec.scala:66-76`.
#[test]
fn source_from_materializer_propagates_attributes_when_nested() {
  let mat = StreamSystem::start();
  let source = Source::from_materializer(|_, _| {
    let inner = Source::from_materializer(|_, attributes| Ok(Source::single(name_of(attributes))));
    Ok(inner.map_materialized_value(|_| NotUsed))
  })
  .add_attributes(Attributes::name(ME));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_next(String::from("setup-my-name-setup")).expect_complete();
}

/// `FromMaterializationSpec.scala:104-113`: a failure of the factory fails the stream and the value.
#[test]
fn source_from_materializer_handles_a_factory_failure() {
  let mat = StreamSystem::start();
  let source = Source::<i32>::from_materializer(|_, _| Err(StreamError::from_message("factory-boom")));
  let (value, probe) = source.to_mat(TestSink::probe(), Keep::both).run(&mat).expect("the stream runs");
  probe.expect_subscription();
  assert_eq!(probe.expect_error().to_string(), "factory-boom");
  assert_eq!(outcome(&mat, &value).expect_err("no source was created").to_string(), "factory-boom");
}

/// `SetupStage.scala:108`: a failure of the created source reaches downstream.
#[test]
fn source_from_materializer_propagates_a_failure_of_the_created_source() {
  let mat = StreamSystem::start();
  let source = Source::<i32>::from_materializer(|_, _| Ok(Source::failed(StreamError::from_message("inner-boom"))));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.expect_subscription();
  assert_eq!(probe.expect_error().to_string(), "inner-boom");
}

/// `FromMaterializationSpec.scala:146-164`.
#[test]
fn flow_from_materializer_runs_the_created_flow_and_propagates_its_value() {
  let mat = StreamSystem::start();
  let flow = Flow::from_materializer(|_, attributes| {
    let name = name_of(attributes);
    Ok(Flow::from_function(|x: i32| x * 2).map_materialized_value(move |_| name.clone()))
  })
  .add_attributes(Attributes::name(ME));
  let graph = Source::from_vec(vec![21, 22]).via_mat(flow, Keep::right).to_mat(TestSink::probe(), Keep::both);
  let (value, probe) = graph.run(&mat).expect("the stream runs");
  assert_eq!(probe.request(2).expect_next_n(2), vec![42, 44]);
  probe.expect_complete();
  assert_eq!(outcome(&mat, &value).expect("the created flow materializes"), "setup-my-name");
}

/// `FromMaterializationSpec.scala:204-213`: a factory failure cancels upstream and fails downstream.
#[test]
fn flow_from_materializer_handles_a_factory_failure() {
  let mat = StreamSystem::start();
  let upstream = TestPublisher::<i32>::probe();
  let flow = Flow::<i32, i32, NotUsed>::from_materializer(|_, _| Err(StreamError::from_message("flow-boom")));
  let graph = Source::from_publisher(upstream).via_mat(flow, Keep::right).to_mat(TestSink::probe(), Keep::both);
  let (value, probe) = graph.run(&mat).expect("the stream runs");
  probe.expect_subscription();
  assert_eq!(probe.expect_error().to_string(), "flow-boom");
  assert_eq!(outcome(&mat, &value).expect_err("no flow was created").to_string(), "flow-boom");
}

/// `FromMaterializationSpec.scala:246-262`.
#[test]
fn sink_from_materializer_attaches_the_created_sink_and_propagates_its_value() {
  let mat = StreamSystem::start();
  let sink = Sink::from_materializer(|_, attributes| {
    let name = name_of(attributes);
    Ok(TestSink::probe().map_materialized_value(move |probe| (name.clone(), probe)))
  })
  .add_attributes(Attributes::name(ME));
  let upstream = TestPublisher::<i32>::probe();
  let value = Source::from_publisher(upstream.clone()).run_with(&sink, &mat).expect("the stream runs");
  upstream.send_next(1);
  let (name, probe) = loop {
    if let Some(created) = value.value() {
      break created.expect("the created sink materializes");
    }
    thread::yield_now();
  };
  assert_eq!(name, "my-name-setup");
  probe.request(1).expect_next(1);
  upstream.send_complete();
  probe.expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FromMaterializationSpec.scala:302-309`.
#[test]
fn sink_from_materializer_handles_a_factory_failure() {
  let mat = StreamSystem::start();
  let sink = Sink::<i32, NotUsed>::from_materializer(|_, _| Err(StreamError::from_message("sink-boom")));
  let value = Source::single(1).run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(outcome(&mat, &value).expect_err("no sink was created").to_string(), "sink-boom");
}
