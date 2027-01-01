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

extern crate fraktor_actor;

use alloc::{boxed::Box, string::ToString, vec, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};

use super::Source;
use crate::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::Sink,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment, GraphStage},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::MapStage,
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::{NotUsed, TraversalBuilder},
};

struct Refuse;

impl Publisher<i32> for Refuse {
  fn subscribe(&self, _: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    Err(StreamError::from_message("second attachment failed"))
  }
}

struct Observer(LockCell<Option<StreamError>>);

impl Subscriber<i32> for Observer {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.0.with(|slot| *slot = Some(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn failed_attachment_rolls_back_only_the_direct_subscriptions_of_this_traversal() {
  for retained in [false, true] {
    let mat = StreamMaterializer::defaults();
    let unrelated = ActorOutputBoundary::new();
    let _running = Source::from_publisher(unrelated.clone())
      .to(Sink::from_subscriber(Arc::new(Observer(LockCell::new(None)))))
      .closed()
      .unwrap()
      .materialize_islands(&MaterializationEnv::empty().with_materializer(mat.clone()))
      .expect("the unrelated stream runs");
    let env =
      if retained { MaterializationEnv::empty().with_materializer(mat.clone()) } else { MaterializationEnv::empty() };
    let first = ActorOutputBoundary::new();
    let observer = Arc::new(Observer(LockCell::new(None)));
    let mut builder = GraphDsl::new();
    for (source, subscriber) in [
      (Source::from_publisher(first.clone()), observer.clone()),
      (Source::from_publisher(Arc::new(Refuse)), Arc::new(Observer(LockCell::new(None)))),
    ] {
      let (out, left) = source.graph.add_to(&mut builder).unwrap();
      let (input, right) = Sink::from_subscriber(subscriber).graph().add_to(&mut builder).unwrap();
      builder.connect(out, input).unwrap();
      builder.discard(left).unwrap();
      builder.discard(right).unwrap();
    }
    let graph = builder.build_closed().unwrap();
    let error = graph.materialize_islands(&env).err().expect("second publisher must refuse");
    assert_eq!(error.to_string(), "second attachment failed");
    assert!(first.is_downstream_cancelled(), "first subscription still running");
    assert!(observer.0.with(|slot| slot.as_ref().is_some_and(|reason| reason.same_instance(&error))));
    assert_eq!(mat.retained_count(), 1, "only the unrelated stream remains");
    assert!(!unrelated.is_downstream_cancelled());
  }
}

/// `TraversalBuilderSpec.scala:506-509`. `Source.fromGraph` returns the source that it gets
/// (`Source.scala:381`), and `Source(Nil)` is `Source.empty` (`Source.scala:440`).
#[test]
fn source_empty_is_found_as_the_empty_source() {
  let empty = Source::<i32>::empty();
  let copy = empty.clone();
  assert!(empty.graph().is_empty_source() && copy.graph().is_empty_source());
  assert!(Source::from_graph(empty.graph().clone()).graph().is_empty_source());
  assert!(Source::<i32>::from_vec(Vec::new()).graph().is_empty_source());
  assert!(*copy.graph() == *Source::empty().graph(), "`Source.empty` is one value");
}

/// Pekko compares references (`TraversalBuilder.scala:438-443`), so a source that is made from
/// `Source.empty` is another one, also when it changes nothing.
#[test]
fn a_source_made_from_source_empty_is_not_the_empty_source() {
  let made: [(&str, Source<i32>); 6] = [
    ("withAttributes", Source::empty().with_attributes(Attributes::none())),
    ("addAttributes", Source::empty().add_attributes(Attributes::none())),
    ("named", Source::empty().named("empty")),
    ("async", Source::empty().async_boundary()),
    ("mapMaterializedValue", Source::empty().map_materialized_value(|_| NotUsed)),
    ("via", Source::empty().via_stage(MapStage::new(|element: i32| element))),
  ];
  for (name, source) in made {
    assert!(!source.graph().is_empty_source(), "{name}");
  }
  let imported = GraphFragment::new(|builder| Source::<i32>::empty().graph().add_to(builder));
  assert!(!Source::from_graph(imported).graph().is_empty_source(), "a graph around it");
  assert!(!Source::from_vec(Vec::from([1])).graph().is_empty_source(), "an element");
}

/// An element that counts its clones.
struct Counted {
  value: i32,
  clones: Arc<AtomicUsize>,
}

impl Clone for Counted {
  fn clone(&self) -> Self {
    self.clones.fetch_add(1, Ordering::SeqCst);
    Self { value: self.value, clones: self.clones.clone() }
  }
}

/// Keeps the values that arrive.
struct Values(Arc<LockCell<Vec<i32>>>);

impl InHandler for Values {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<Counted>(InletId::new(0))?;
    self.0.with(|values| values.push(element.value));
    Ok(())
  }
}

/// Runs `stage` once and returns the values that it emits.
fn emitted(stage: &impl GraphStage) -> Vec<i32> {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let cx = CreateContext::new(&attributes, &env);
  let (logic, _) = stage.create_logic_and_materialized_value(Vec::new(), vec![0], &cx).unwrap();
  let values = Arc::new(LockCell::new(Vec::new()));
  let mut sink = StageLogic::new(vec![0], Vec::new());
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(Values(values.clone())));
  let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.execute(100);
  assert!(graph.is_completed(), "the source completes with its element");
  values.with(|values| values.clone())
}

/// Asserts that the source shows its element without a clone, and makes one clone for each run.
fn assert_cloned_only_by_a_run(construct: fn(Counted) -> Source<Counted>) {
  let clones = Arc::new(AtomicUsize::new(0));
  let source = construct(Counted { value: 7, clones: clones.clone() });
  let stage = TraversalBuilder::get_single_source(source.graph()).expect("a single source");
  assert_eq!(stage.elem().value, 7);
  assert_eq!(clones.load(Ordering::SeqCst), 0, "clones before the first run");
  for run in 1..=2 {
    assert_eq!(emitted(&*stage), [7], "run {run}");
    assert_eq!(clones.load(Ordering::SeqCst), run, "clones after run {run}");
  }
}

/// Pekko keeps one reference to the element (`SingleSource(val elem: T)`, `GraphStages.scala:285-300`).
#[test]
fn source_single_clones_its_element_only_when_it_runs() {
  assert_cloned_only_by_a_run(Source::single);
}

/// `Source(Seq(a))` is `Source.single(a)` (`Source.scala:441`).
#[test]
fn a_source_of_one_element_clones_it_only_when_it_runs() {
  assert_cloned_only_by_a_run(|element| Source::from_vec(vec![element]));
}
