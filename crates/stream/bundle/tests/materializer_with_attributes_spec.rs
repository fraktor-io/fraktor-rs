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

//! Port of `stream-tests/.../MaterializerWithAttributesSpec.scala` (#1888).

use std::{
  convert::Infallible,
  sync::mpsc::{channel, Sender},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute, NameAttribute},
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  materializer::{StreamMaterializer, SystemMaterializer},
  shape::Outlet,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::{MatValue, TraversalBuilder},
};

use crate::support::{started_system_with_dispatchers, TestTime};

const STREAM_DISPATCHER: &str = "pekko.test.stream-dispatcher";

/// Completes immediately and materializes the attributes it was materialized with
/// (`MaterializerWithAttributesSpec.scala:31-45`).
struct AttributesSource;

struct CompleteOnPull;

impl OutHandler for CompleteOnPull {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for AttributesSource {
  type Shape = Outlet<Infallible>;
  type Mat = Attributes;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Attributes), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_pre_start(|cx| {
      cx.complete_stage();
      Ok(())
    });
    logic.set_out_handler(0, Box::new(CompleteOnPull));
    Ok((logic, cx.inherited().clone()))
  }
}

fn attributes_source() -> Source<Infallible, Attributes> {
  Source::from_graph(GraphFragment::from_stage(AttributesSource))
}

fn run(source: Source<Infallible, Attributes>, materializer: &StreamMaterializer) -> Attributes {
  source.to(Sink::ignore()).run(materializer).expect("the stream runs")
}

fn names(attributes: &Attributes) -> Vec<&str> {
  attributes.filtered::<NameAttribute>().into_iter().map(NameAttribute::name).collect()
}

/// `Materializer(system, attributes)` (`Materializer.scala:279-280`).
fn system_materializer(system: &ActorSystem, attributes: Attributes) -> StreamMaterializer {
  SystemMaterializer::get(system)
    .create_additional_system_materializer_with_attributes(attributes)
    .expect("a system level materializer")
}

/// `MaterializerWithAttributesSpec.scala:72-82`.
#[test]
fn a_system_level_materializer_applies_its_attributes_to_streams_it_materializes() {
  let (system, _) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &[]);
  let with_attributes = system_materializer(&system, Attributes::name("foo"));
  let attributes = run(attributes_source(), &with_attributes);
  assert!(names(&attributes).contains(&"foo"), "{attributes:?}");

  let other = SystemMaterializer::get(&system).create_additional_system_materializer().expect("a materializer");
  let other_attributes = run(attributes_source(), &other);
  assert!(!names(&other_attributes).contains(&"foo"), "{other_attributes:?}");

  with_attributes.shutdown();
}

/// `MaterializerWithAttributesSpec.scala:84-98`.
#[test]
fn attributes_on_the_stream_override_the_materializer_default_attributes() {
  let (system, _) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &[]);
  let buffer = |size| Attributes::input_buffer(size, size).expect("a valid buffer");
  let sizes = |attributes: &Attributes| attributes.get::<InputBufferAttribute>().map(|b| (b.initial(), b.max()));
  let with_attributes = system_materializer(&system, buffer(1));

  assert_eq!(sizes(&run(attributes_source(), &with_attributes)), Some((1, 1)));
  let overridden = run(attributes_source().with_attributes(buffer(2)), &with_attributes);
  assert_eq!(sizes(&overridden), Some((2, 2)));

  with_attributes.shutdown();
}

struct DoIt;

/// `MaterializerWithAttributesSpec.scala:47-62`.
struct StreamActor;

impl Actor for StreamActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<DoIt>().is_some() {
      let bar = StreamMaterializer::from_context_with_attributes(context, Attributes::name("bar"));
      let first = run(attributes_source(), &bar.map_err(ActorError::custom)?);
      let plain = StreamMaterializer::from_context_with_attributes(context, Attributes::none());
      let second = run(attributes_source(), &plain.map_err(ActorError::custom)?);

      let sender = context.sender();
      context.tell(&sender, first);
      context.tell(&sender, second);
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

/// The `testActor` that receives the answers.
struct Answers(Sender<Attributes>);

impl Actor for Answers {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let attributes = message.downcast_ref::<Attributes>().expect("only attributes are sent").clone();
    self.0.send(attributes).map_err(ActorError::custom)
  }
}

/// `MaterializerWithAttributesSpec.scala:102-113`.
#[test]
fn an_actor_context_materializer_applies_its_attributes_to_streams_it_materializes() {
  let (mut system, _) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &[STREAM_DISPATCHER]);
  let (answers, received) = channel();
  let test_actor = system.actor_of(Props::new(move || Answers(answers.clone())));
  let stream_actor = system.actor_of(Props::new(|| StreamActor).with_dispatcher(STREAM_DISPATCHER));
  stream_actor.tell(DoIt, test_actor);

  let [first, last] =
    [(); 2].map(|()| received.recv_timeout(TestTime::dilated(Duration::from_secs(3))).expect("two answers"));
  assert!(names(&first).contains(&"bar"), "{first:?}");
  assert!(!names(&last).contains(&"bar"), "{last:?}");
}

#[test]
fn materializer_with_attributes_applies_default_attributes_to_streams() {
  let (_system, base) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &["custom-mat"]);
  let custom =
    base.with_attributes(Attributes::input_buffer(8, 32).unwrap().and(&Attributes::dispatcher("custom-mat")));

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let buf = attrs.mandatory_attribute::<InputBufferAttribute>()?.max();
    let disp = attrs.mandatory_attribute::<DispatcherAttribute>()?.dispatcher().to_string();
    Ok((StageLogic::new(ins, outs), MatValue::new((buf, disp))))
  });
  b.complete().unwrap();

  let (buf, disp) =
    custom.materialize_traversal(&b.build_traversal().unwrap()).unwrap().downcast::<(u32, String)>().unwrap();
  assert_eq!(buf, 32);
  assert_eq!(disp, "custom-mat");
}

#[test]
fn stream_level_attributes_override_materializer_with_attributes() {
  let (_system, base) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &["mat-disp", "stream-disp"]);
  let custom = base.with_attributes(Attributes::dispatcher("mat-disp"));
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok((StageLogic::new(ins, outs), MatValue::new(disp)))
  });
  b.set_attributes(Attributes::dispatcher("stream-disp"));
  b.complete().unwrap();

  let disp = custom.materialize_traversal(&b.build_traversal().unwrap()).unwrap().downcast::<String>().unwrap();
  assert_eq!(disp, "stream-disp");
}
