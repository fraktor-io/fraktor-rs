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

//! Port of the cases of Pekko v2.0.0 `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala`
//! that are about the inner sources which `FlattenMerge` reads without running them (`:230-416`).
//!
//! `Flow` has no `flatMapMerge` yet, so [`flat_map_merge`] wires `map(f).via(new FlattenMerge(breadth))`
//! (`Flow.scala:2861-2862`). The module next to this one names the stand-ins of the sources that are missing.

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  future::ready,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::StreamError,
  operators::{BufferStage, OverflowStrategy},
};

use super::{
  flow_flat_map_concat_parallelism_spec::{
    after_a_millisecond, assert_no_stage_left, future, lazy, next_int, on_boom_complete, random_sources,
    run_with_probe, successful, sum, to_seq, BoomError, CHECK_VALUES,
  },
  stream_system,
};
use crate::{fusing_spec::flat_map_merge, stream_system::StreamSystem, stream_test_kit_spec::dilated};

/// `Source(sources).flatMapMerge(breadth, identity)`.
fn merge_all(breadth: usize, sources: Vec<Source<i32>>) -> Source<i32> {
  Source::from_vec(sources).via(flat_map_merge(breadth, |source| source))
}

/// `source.runWith(toSet).futureValue`.
fn to_set(source: Source<i32>, mat: &StreamSystem) -> BTreeSet<i32> {
  to_seq(source, mat).into_iter().collect()
}

/// `expectNoMessage(100.millis)`.
const QUIET: Duration = Duration::from_millis(100);

/// `FlowFlattenMergeSpec.scala:230-232`.
#[test]
fn work_with_optimized_source_single() {
  let mat = stream_system();
  let source = Source::from_vec((0..=3).collect()).flat_map_concat(Source::single);
  assert_eq!(to_seq(source, &mat), [0, 1, 2, 3]);
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:234-247`.
#[test]
fn work_with_optimized_source_single_when_slow_demand() {
  let mat = stream_system();
  let probe = run_with_probe(&Source::from_vec((0..=4).collect()).flat_map_concat(Source::single), &mat);
  probe.request(3).expect_next_n_elements([0, 1, 2]);
  sleep(dilated(QUIET));
  probe.expect_no_message();
  probe.request(10).expect_next_n_elements([3, 4]).expect_complete();
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:249-290`.
#[test]
fn work_with_mix_of_source_single_and_other_sources_when_slow_demand() {
  let mat = stream_system();
  let sources = vec![
    Source::single(0),
    Source::single(1),
    Source::from_vec((2..=4).collect()),
    Source::single(5),
    Source::from_vec(vec![6]),
    Source::single(7),
    Source::from_vec((8..=10).collect()),
    Source::single(11),
  ];
  let probe = run_with_probe(&Source::from_vec(sources).flatten(), &mat);
  for next in [0..=2, 3..=3, 4..=4, 5..=7] {
    probe.request(i64::from(next.end() - next.start() + 1)).expect_next_n_elements(next);
    sleep(dilated(QUIET));
    probe.expect_no_message();
  }
  probe.request(10).expect_next_n_elements(8..=11).expect_complete();
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:294-309`.
#[test]
fn work_with_value_presented_sources_with_breadth() {
  let mut mat = stream_system();
  for breadth in CHECK_VALUES {
    let sources = vec![
      Source::empty(),
      Source::single(1),
      Source::empty(),
      Source::from_vec(vec![2, 3, 4]),
      successful(Some(5)),
      lazy(|| Some(6)),
      after_a_millisecond(&mut mat, Some(7)),
    ];
    assert_eq!(to_set(merge_all(breadth, sources), &mat), (1..=7).collect(), "{breadth}");
    assert_no_stage_left(&mat);
  }
}

/// `FlowFlattenMergeSpec.scala:327-336`.
#[test]
fn work_with_generated_value_presented_sources_with_breadth() {
  let mut mat = stream_system();
  for breadth in CHECK_VALUES {
    let (expected, sources) = random_sources(&mut mat, 10_000);
    assert_eq!(sum(&merge_all(breadth, sources), &mat), expected, "{breadth}");
    assert_no_stage_left(&mat);
  }
}

/// `FlowFlattenMergeSpec.scala:338-352`.
#[test]
fn work_with_value_presented_failed_sources() {
  let mat = stream_system();
  let sources = vec![
    Source::empty(),
    Source::single(1),
    Source::empty(),
    Source::from_vec(vec![2, 3, 4]),
    future(|| ready(Err(StreamError::from_error(BoomError)))),
    lazy(|| Some(5)),
  ];
  let source = merge_all(next_int(1, 129), sources).via(on_boom_complete());
  assert!(to_set(source, &mat).is_subset(&(1..=5).collect()));
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:354-368`.
#[test]
fn treat_success_null_future_inner_sources_as_completion_without_element() {
  let mut mat = stream_system();
  let sources =
    vec![successful(None), Source::single(1), after_a_millisecond(&mut mat, None), lazy(|| None), Source::single(2)];
  assert_eq!(to_set(merge_all(next_int(1, 129), sources), &mat), BTreeSet::from([1, 2]));
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:371-389`. `Source.lazySingle` shows no value, so each of them runs.
#[test]
fn avoid_pre_materialization_for_value_presented_sources() {
  let mat = stream_system();
  let breadth = next_int(4, 65);
  let count = breadth as i32 * 3;
  let materializations = Arc::new(AtomicUsize::new(0));
  let counter = materializations.clone();
  let source = Source::from_vec((1..=count).collect()).via(flat_map_merge(breadth, move |value| {
    let counter = counter.clone();
    lazy(move || {
      counter.fetch_add(1, Ordering::SeqCst);
      Some(value)
    })
  }));
  let probe = run_with_probe(&source, &mat);
  let elements: BTreeSet<i32> = probe.request(i64::from(count)).expect_next_n(count as usize).into_iter().collect();
  assert_eq!(elements, (1..=count).collect(), "breadth is {breadth}");
  probe.expect_complete();
  assert_eq!(materializations.load(Ordering::SeqCst), count as usize, "breadth is {breadth}");
  assert_no_stage_left(&mat);
}

/// `FlowFlattenMergeSpec.scala:391-416`.
#[test]
fn only_materialize_non_value_presented_inner_sources() {
  let mat = stream_system();
  let breadth = next_int(4, 65);
  let count = breadth as i32 * 3;
  let materializations = Arc::new(AtomicUsize::new(0));
  let counter = materializations.clone();
  let source = Source::from_vec((1..=count * 2).collect()).via(flat_map_merge(breadth, move |value| {
    if value % 2 == 0 {
      return Source::single(value);
    }
    let counter = counter.clone();
    let single = lazy(move || {
      counter.fetch_add(1, Ordering::SeqCst);
      Some(value)
    });
    single.via_stage(BufferStage::new(1, OverflowStrategy::Backpressure))
  }));
  let probe = run_with_probe(&source, &mat);
  let elements = probe.request(i64::from(count) * 2).expect_next_n(count as usize * 2);
  assert_eq!(elements.into_iter().collect::<BTreeSet<_>>(), (1..=count * 2).collect(), "breadth is {breadth}");
  probe.expect_complete();
  assert_eq!(materializations.load(Ordering::SeqCst), count as usize, "breadth is {breadth}");
  assert_no_stage_left(&mat);
}
