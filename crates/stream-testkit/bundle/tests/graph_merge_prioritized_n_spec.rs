// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/GraphMergePrioritizedNSpec.scala` (Pekko v2.0.0).
//!
//! `Source.mergePrioritizedN` of three sources is `Source.combine` with `MergePrioritized`
//! (`Source.scala:798-813, 1141-1151`), so the port wires that junction. `initialDelay` is the
//! `InitialDelayStage` with the timers of the running stream.

extern crate fraktor_actor;

use std::{any::Any, iter, marker::PhantomData, sync::Arc, time::Duration};

use fraktor_stream_kernel::{
  async_time::timers::InitialDelayStage,
  kernel::{
    attributes::{Attribute, Attributes},
    boundary::Subscription,
    dsl::{RunnableGraph, Sink, Source},
    error::StreamError,
    graph_ops::{junction::MergePrioritized, GraphFragment},
    operators::{FlowStage, TypedFlowStage},
    stage::{CreateContext, StageLogic},
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{junction_streams::connect_source, stream_system::StreamSystem, stream_test_kit_spec::dilated};

const ELEMENT_COUNT: usize = 20_000;

/// `initialDelay(delay)`.
struct InitialDelay<T>(Duration, PhantomData<fn() -> T>);

impl<T: Send + 'static> FlowStage for InitialDelay<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (registry, id) = cx.env().timers().zip(cx.stage_id()).expect("the timers of a running stream");
    let mut logic = InitialDelayStage::new(self.0).build_stage_logic(id, in_conn, out_conn, registry);
    logic.set_attributes(cx.inherited());
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for InitialDelay<T> {
  type In = T;
  type Out = T;
}

type Prioritized = (Source<i32>, u64);

/// `Source.mergePrioritizedN(sourcesAndPriorities, eagerComplete = false)`.
fn merge_prioritized_n(sources_and_priorities: [Prioritized; 3]) -> Source<i32> {
  let priorities = sources_and_priorities.each_ref().map(|(_, priority)| *priority);
  Source::from_graph(GraphFragment::new(move |b| {
    let merge = b.add(MergePrioritized::<i32>::new(&priorities, false).expect("valid priorities"));
    for (port, (source, _)) in sources_and_priorities.iter().enumerate() {
      connect_source(b, source, merge.in_port(port));
    }
    Ok((merge.outlet(), b.not_used()))
  }))
}

/// `threeSourceMerge` (`GraphMergePrioritizedNSpec.scala:139-147`).
fn three_source_merge(
  sources_and_priorities: [Prioritized; 3],
  probe: &Arc<TestSubscriber<i32>>,
) -> RunnableGraph<NotUsed> {
  merge_prioritized_n(sources_and_priorities)
    .via_stage(InitialDelay(dilated(Duration::from_millis(50)), PhantomData))
    .to(Sink::from_subscriber(probe.clone()))
}

/// Requests one element at a time, `count` times.
fn collect(probe: &TestSubscriber<i32>, subscription: &dyn Subscription, count: usize) -> Vec<i32> {
  iter::repeat_with(|| {
    subscription.request(1).expect("request");
    probe.expect_next_pf(|element| Some(*element))
  })
  .take(count)
  .collect()
}

fn run_and_collect(sources_and_priorities: [Prioritized; 3], count: usize) -> Vec<i32> {
  let mat = StreamSystem::start();
  let probe = TestSubscriber::manual_probe();
  three_source_merge(sources_and_priorities, &probe).run(&mat).expect("the stream runs");
  let subscription = probe.expect_subscription();
  collect(&probe, &*subscription, count)
}

fn continually(element: i32, count: usize) -> Source<i32> {
  Source::from_vec(vec![element; count])
}

fn empty() -> Source<i32> {
  Source::from_vec(Vec::new())
}

fn counts(collected: &[i32]) -> [usize; 3] {
  [1, 2, 3].map(|value| collected.iter().filter(|element| **element == value).count())
}

/// `(left / right) should ===(expected +- 1)`.
fn assert_ratio(left: usize, right: usize, expected: f64) {
  let ratio = left as f64 / right as f64;
  assert!((ratio - expected).abs() <= 1.0, "{left} / {right} = {ratio}, expected {expected} +- 1");
}

#[test]
fn stream_data_from_all_sources() {
  let mat = StreamSystem::start();
  let sources =
    [(Source::from_vec(vec![1, 2, 3]), 6), (Source::from_vec(vec![4, 5, 6]), 3), (Source::from_vec(vec![7, 8, 9]), 1)];
  let probe = TestSubscriber::manual_probe();
  three_source_merge(sources, &probe).run(&mat).expect("the stream runs");
  let subscription = probe.expect_subscription();

  let mut collected = collect(&probe, &*subscription, 9);
  collected.sort_unstable();
  assert_eq!(collected, [1, 2, 3, 4, 5, 6, 7, 8, 9]);
  probe.expect_complete();
}

#[test]
fn stream_data_with_priority() {
  let sources =
    [(continually(1, ELEMENT_COUNT), 6), (continually(2, ELEMENT_COUNT), 3), (continually(3, ELEMENT_COUNT), 1)];
  let [ones, twos, threes] = counts(&run_and_collect(sources, ELEMENT_COUNT));
  assert_ratio(ones, twos, 2.0);
  assert_ratio(ones, threes, 6.0);
  assert_ratio(twos, threes, 3.0);
}

#[test]
fn stream_data_when_only_one_source_produces() {
  let sources = [(continually(1, 10), 6), (empty(), 3), (empty(), 1)];
  assert_eq!(counts(&run_and_collect(sources, 10)), [10, 0, 0]);
}

#[test]
fn stream_data_with_priority_when_only_two_sources_produce() {
  let sources = [(continually(1, ELEMENT_COUNT), 6), (continually(2, ELEMENT_COUNT), 3), (empty(), 1)];
  let [ones, twos, threes] = counts(&run_and_collect(sources, ELEMENT_COUNT));
  assert_eq!(threes, 0);
  assert_ratio(ones, twos, 2.0);
}

#[derive(Debug)]
struct MyPriority(u64);

impl Attribute for MyPriority {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

fn with_priority(source: Source<i32>, priority: u64) -> Prioritized {
  let source = source.add_attributes(Attributes::from_attribute(MyPriority(priority)));
  // The priority 0 is refused, as the default -1 of the original is.
  let priority = source.attributes().get::<MyPriority>().map_or(0, |attribute| attribute.0);
  (source, priority)
}

#[test]
fn get_priority_from_graph() {
  let sources = [with_priority(continually(1, 10), 6), with_priority(empty(), 3), with_priority(empty(), 1)];
  assert_eq!(counts(&run_and_collect(sources, 10)), [10, 0, 0]);
}
