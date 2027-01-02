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
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Graphs of the stream linear operators cookbook example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `docs/src/test/scala/docs/stream/operators/Map.scala:25-28` (`#map`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Filter.scala:26-39` (`#filter`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Fold.scala:25-37` (`#histogram`, `#fold`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Grouped.scala:25-35` (`#grouped`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Scan.scala:25-34` (`#scan`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/MapConcat.scala:29-40` (`#map-concat`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Take.scala:23-28` (`#take`)
//! - `docs/src/test/scala/docs/stream/operators/sink/Fold.scala:26-31` (`#fold`)
//! - `docs/src/test/scala/docs/stream/operators/sink/Collection.scala:26-31` (`#collection`)

mod histogram;

use std::ops::RangeInclusive;

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Source},
  operators::{basic_sources_sinks::SinkValue, sink::SinkCompletion, AccumulateStage, MapStage},
  traversal::Keep,
};
pub use histogram::Histogram;

use crate::stream_support::{fold_sink, foreach_sink, plain_flow, seq_sink};

const LOREM: &str = "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt \
                     ut labore et dolore magna aliqua";

fn numbers(range: RangeInclusive<i32>) -> Source<i32> {
  Source::from_vec(range.collect())
}

fn collected<T: Clone + Send + Sync + 'static>(source: Source<T>) -> RunnableGraph<SinkValue<Vec<T>>> {
  source.to_mat(seq_sink(), Keep::right)
}

/// `map`: turns the numbers 1 to 10 into text.
#[must_use]
pub fn map_to_text() -> RunnableGraph<SinkValue<Vec<String>>> {
  collected(numbers(1..=10).via_stage(MapStage::new(|number: i32| number.to_string())))
}

/// `filter`: keeps the words of more than `length` characters.
#[must_use]
pub fn words_longer_than(length: usize) -> RunnableGraph<SinkValue<Vec<&'static str>>> {
  let words = Source::from_vec(LOREM.split(' ').collect());
  collected(words.via(plain_flow(move |flow| flow.filter(move |word: &&str| word.len() > length))))
}

/// `fold`: counts the numbers 1 to 150 in a [`Histogram`], which the stage emits at the end of the stream.
#[must_use]
pub fn fold_histogram() -> RunnableGraph<SinkValue<Vec<Histogram>>> {
  collected(numbers(1..=150).via_stage(AccumulateStage::fold(Histogram::default(), Histogram::add)))
}

/// `grouped`: puts the numbers 1 to 7 into groups of `size`; the last group may be shorter.
///
/// # Panics
///
/// Panics when `size` is zero.
#[must_use]
pub fn groups_of(size: usize) -> RunnableGraph<SinkValue<Vec<Vec<i32>>>> {
  collected(numbers(1..=7).via(plain_flow(move |flow| flow.grouped(size).map_context(drop))))
}

/// `grouped` and `map`: adds up each group of [`groups_of`].
///
/// # Panics
///
/// Panics when `size` is zero.
#[must_use]
pub fn sums_of_groups_of(size: usize) -> RunnableGraph<SinkValue<Vec<i32>>> {
  let groups = numbers(1..=7).via(plain_flow(move |flow| flow.grouped(size).map_context(drop)));
  collected(groups.via_stage(MapStage::new(|group: Vec<i32>| group.iter().sum())))
}

/// `scan`: emits the start value 0 and then each running total of the numbers 1 to 5.
#[must_use]
pub fn scan_running_total() -> RunnableGraph<SinkValue<Vec<i32>>> {
  collected(numbers(1..=5).via_stage(AccumulateStage::scan(0, |total: &mut i32, number: i32| *total += number)))
}

/// `mapConcat`: emits each of the numbers 1 to 3 twice.
#[must_use]
pub fn map_concat_duplicates() -> RunnableGraph<SinkValue<Vec<i32>>> {
  collected(numbers(1..=3).via(plain_flow(|flow| flow.map_concat(|number| [number, number]))))
}

/// `take`: passes the first `count` of the numbers 1 to 5 and then completes.
#[must_use]
pub fn take_first(count: usize) -> RunnableGraph<SinkValue<Vec<i32>>> {
  collected(numbers(1..=5).via(plain_flow(move |flow| flow.take(count))))
}

/// `Sink.fold`: adds up the numbers 1 to 100 in the sink.
#[must_use]
pub fn sum_in_sink() -> RunnableGraph<SinkValue<i32>> {
  numbers(1..=100).to_mat(fold_sink(0, |sum, number| *sum += number), Keep::right)
}

/// `Sink.seq`: collects the numbers 1 to 5 in the sink (Pekko shows it with `Sink.collection`).
#[must_use]
pub fn collect_in_sink() -> RunnableGraph<SinkValue<Vec<i32>>> {
  collected(numbers(1..=5))
}

/// `Sink.foreach`: calls `f` for each of the numbers 1 to 3.
#[must_use]
pub fn for_each_number(f: impl Fn(i32) + Send + Sync + 'static) -> RunnableGraph<SinkCompletion> {
  numbers(1..=3).to_mat(foreach_sink(f), Keep::right)
}
