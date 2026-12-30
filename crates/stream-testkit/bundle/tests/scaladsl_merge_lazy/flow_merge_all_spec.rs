// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0 `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMergeAllSpec.scala`.

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  iter,
  sync::{mpsc::channel, Arc},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  graph_ops::{junction::Merge, GraphFlow},
  operators::{recover::RecoverSource, sink::ForeachSink, AccumulateStage},
  shape::FlowShape,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink, TestSubscriber};

use super::stream_system;
use crate::{
  from_materialization_spec::sink_of,
  fusing_spec::source_of,
  stage_blueprint::{await_result, await_some, head},
};

/// `Source(range)`.
fn range(elements: impl Iterator<Item = i32>) -> Source<i32> {
  Source::from_vec(elements.collect())
}

/// `Source.repeat(element)`.
fn repeat(element: i32) -> Source<i32> {
  source_of(RecoverSource::from_iterator(move || iter::repeat(element)))
}

/// `source.mergeAll(those, eagerComplete)`, wired from `Merge` as in `Flow.scala:3521-3532`.
fn merge_all(source: Source<i32>, those: Vec<Source<i32>>, eager_complete: bool) -> Source<i32> {
  if those.is_empty() {
    return source;
  }
  let merged: Flow<i32, i32, NotUsed> = Flow::from_graph(GraphFlow::new(move |b| {
    let merge = b.add(Merge::<i32>::new(those.len() + 1, eager_complete).expect("a valid number of inputs"));
    for (index, that) in those.iter().enumerate() {
      let (outlet, value) = that.graph().add_to(b)?;
      b.discard(value)?;
      b.connect(outlet, merge.in_port(index + 1))?;
    }
    Ok((FlowShape::new(merge.in_port(0), merge.outlet()), b.not_used()))
  }));
  source.via(merged)
}

/// `fold(Set.empty[Int])((set, i) => set + i)`.
fn fold_to_set() -> AccumulateStage<i32, BTreeSet<i32>> {
  AccumulateStage::fold(BTreeSet::new(), |set: &mut BTreeSet<i32>, element| {
    set.insert(element);
  })
}

/// `FlowMergeAllSpec.scala:25-36`.
#[test]
fn merge_all_upstream_elements_to_its_downstream() {
  let mat = stream_system();
  let merged = merge_all(range(1..=3), vec![range(4..=6), range(7..=10)], false);
  let probe: Arc<TestSubscriber<BTreeSet<i32>>> =
    merged.via_stage(fold_to_set()).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_next((1..=10).collect()).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowMergeAllSpec.scala:38-45`.
#[test]
fn merge_all_elements_of_the_first_completed_source_to_its_downstream() {
  let mat = stream_system();
  let merged = merge_all(range(1..=2), vec![repeat(3), repeat(4)], true);
  let result = merged.via_stage(fold_to_set()).run_with(&head(), &mat).expect("the stream runs");
  let elements = await_result(&result);
  assert!(elements.is_superset(&BTreeSet::from([1, 2])), "{elements:?}");
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowMergeAllSpec.scala:47-54`.
#[test]
fn merge_single_upstream_elements_to_its_downstream() {
  let mat = stream_system();
  let probe = merge_all(range(1..=3), vec![], false).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(3).expect_next_n_elements(1..=3).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowMergeAllSpec.scala:56-64`. The original prints the elements and checks nothing. The order is
/// not deterministic, so this looks only at which elements arrive.
#[test]
fn works_in_merge_numbers_example() {
  let mat = stream_system();
  let (sender, received) = channel();
  let each = sink_of(ForeachSink::new(move |element: i32| sender.send(element).expect("the test listens")));
  let merged = merge_all(range(1..=3), vec![range(4..=6), range(7..=10)], false);
  let completion = merged.run_with(&each, &mat).expect("the stream runs");
  await_some("the end of the stream", || completion.value()).expect("the stream succeeds");
  let mut elements: Vec<i32> = received.try_iter().collect();
  elements.sort_unstable();
  assert_eq!(elements, (1..=10).collect::<Vec<_>>());
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}
