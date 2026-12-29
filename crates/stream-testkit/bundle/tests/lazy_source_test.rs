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

//! `Source.lazySource` completes together with the last element of the source that it creates
//! (`LazySource.scala:77`, `GraphStage.scala:2128`).

extern crate fraktor_actor;

use std::{
  num::NonZeroUsize,
  sync::{Arc, OnceLock},
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{flatten::FlattenStage, lazy_future_unfold::LazySource, recover::RecoverSource},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

use super::{
  fusing_spec::{flat_map, source_of},
  stage_blueprint::{await_some, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// `Source.lazySource(() => Source(elements))`.
fn lazy(elements: Vec<i32>) -> Source<i32> {
  let source = LazySource::new(move || Ok(Source::from_vec(elements.clone())));
  source_of(source).map_materialized_value(|_| NotUsed)
}

fn probe(source: &Source<i32>, mat: &StreamSystem) -> Arc<TestSubscriber<i32>> {
  source.run_with(&TestSink::probe(), mat).expect("the stream runs")
}

/// `flatMapConcat(parallelism, identity)`.
fn concat(parallelism: usize, sources: Vec<Source<i32>>) -> Source<i32> {
  let parallelism = NonZeroUsize::new(parallelism).expect("a parallelism");
  Source::from_vec(sources).via(flat_map(FlattenStage::concat(parallelism), |source| source))
}

#[test]
fn a_lazy_source_completes_with_its_last_element() {
  let mat = StreamSystem::start();
  let probe = probe(&lazy(vec![1, 2]), &mat);
  probe.request(2).expect_next_n_elements([1, 2]).expect_complete();
}

#[test]
fn concatenated_lazy_sources_complete_with_the_last_element() {
  let mat = StreamSystem::start();
  for parallelism in [1, 2, 4] {
    let probe = probe(&concat(parallelism, vec![lazy(vec![1]), lazy(vec![2])]), &mat);
    probe.request(2).expect_next_n_elements([1, 2]).expect_complete();
  }
}

/// `FlowFlatMapConcatParallelismSpec.scala:199-214`, with a stream for each parallelism. A lazy source
/// of one element stands for `Source.lazyFuture`, which completes with its element as well
/// (`LazyFutureSource.scala:59`).
#[test]
fn value_presented_sources_complete_when_demands_are_slow() {
  let mat = StreamSystem::start();
  let probes = [1, 2, 4, 128].map(|parallelism| {
    let sources =
      vec![source_of(RecoverSource::<i32>::empty()), Source::single(1), Source::from_vec(vec![2, 3, 4]), lazy(vec![5])];
    probe(&concat(parallelism, sources), &mat)
  });
  let expect_no_message = || {
    sleep(dilated(Duration::from_secs(1)));
    probes.iter().for_each(|probe| probe.expect_no_message());
  };
  for probe in &probes {
    probe.request(1).expect_next(1);
  }
  expect_no_message();
  for probe in &probes {
    probe.request(2).expect_next_n_elements([2, 3]);
  }
  expect_no_message();
  for probe in &probes {
    probe.request(2).expect_next_n_elements([4, 5]).expect_complete();
  }
}

/// Gives an element for each demand, and keeps the cause of its cancellation.
struct Endless(Arc<OnceLock<Option<StreamError>>>);

impl OutHandler for Endless {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.set(cause.clone()).expect("one cancellation");
    cx.cancel_stage(cause);
    Ok(())
  }
}

/// Leaves with an error at the first element.
struct LeavesWith(StreamError);

impl InHandler for LeavesWith {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.cancel_stage(Some(self.0.clone()));
    Ok(())
  }
}

/// `LazySourceSpec.scala:243-260` and `:262-272`: the created source gets the cause of the cancellation and
/// the attributes of the lazy source.
#[test]
fn the_created_source_gets_the_cause_and_the_attributes() {
  let mat = StreamSystem::start();
  let (cause, names) = (Arc::new(OnceLock::new()), Arc::new(OnceLock::new()));
  let (seen, named) = (cause.clone(), names.clone());
  let lazy_source = LazySource::new(move || {
    let (seen, named) = (seen.clone(), named.clone());
    let inner = StageBlueprint::new(
      (0, 1),
      |stage| Outlet::<i32>::new(stage, 0),
      move |ins, outs, cx| {
        let mine = cx.inherited().filtered::<NameAttribute>().iter().any(|name| name.name() == "mine");
        named.set(mine).expect("one stage");
        let mut logic = StageLogic::new(ins, outs);
        logic.set_out_handler(0, Box::new(Endless(seen.clone())));
        Ok((logic, NotUsed))
      },
    );
    Ok(Source::from_graph(GraphFragment::from_stage(inner)))
  });
  let boom = StreamError::from_message("boom");
  let left = boom.clone();
  let leaving = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::<i32>::new(stage, 0),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
      logic.set_in_handler(0, Box::new(LeavesWith(left.clone())));
      Ok((logic, NotUsed))
    },
  );
  let source: Source<i32, _> = source_of(lazy_source).add_attributes(Attributes::name("mine"));
  let value = source.to(Sink::from_graph(GraphFragment::from_stage(leaving))).run(&mat).expect("the stream runs");
  let cause = await_some("the cancellation", || cause.get().cloned()).expect("a cause");
  assert!(cause.same_instance(&boom), "{cause}");
  assert_eq!(names.get(), Some(&true), "the attributes reach the created source");
  assert!(matches!(value.value(), Some(Ok(NotUsed))));
}
