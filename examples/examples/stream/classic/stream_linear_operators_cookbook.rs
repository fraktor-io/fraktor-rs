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

//! Stream linear operators (`map`, `filter`, `fold`, `grouped`, `scan`, `mapConcat`, `take`) and value sinks.
//!
//! Teaches:
//! - Appending an operator stage to a `Source` with `Source::via_stage` (`MapStage`, `AccumulateStage`)
//! - Using the operators of `FlowWithContext` on elements without a context (`filter`, `grouped`,
//!   `map_concat`, `take`)
//! - Reading the materialized value of a sink that folds or collects (`SinkValue`), or that calls a
//!   function for each element (`SinkCompletion`)
//! - Running each graph on the actors of an actor system with `StreamMaterializer`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/operators/Map.scala:25-28` (`#map`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Filter.scala:26-39` (`#filter`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Fold.scala:25-37` (`#histogram`, `#fold`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Grouped.scala:25-35` (`#grouped`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Scan.scala:25-34` (`#scan`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/MapConcat.scala:29-40` (`#map-concat`)
//! - `docs/src/test/scala/docs/stream/operators/sourceorflow/Take.scala:23-28` (`#take`)
//! - `docs/src/test/scala/docs/stream/operators/sink/Fold.scala:26-31` (`#fold`)
//! - `docs/src/test/scala/docs/stream/operators/sink/Collection.scala:26-31` (`#collection`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_linear_operators_cookbook`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_examples::{
  run_example,
  stream_linear_operators_cookbook::{
    collect_in_sink, fold_histogram, for_each_number, groups_of, map_concat_duplicates, map_to_text,
    scan_running_total, sum_in_sink, sums_of_groups_of, take_first, words_longer_than,
  },
  stream_support::StreamRunner,
};

fn show_operators(runner: &mut StreamRunner, out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "map: {:?}", runner.run_value(&map_to_text()).map_err(io::Error::other)?)?;
  writeln!(out, "filter: {:?}", runner.run_value(&words_longer_than(6)).map_err(io::Error::other)?)?;
  writeln!(out, "fold: {:?}", runner.run_value(&fold_histogram()).map_err(io::Error::other)?)?;
  writeln!(out, "grouped: {:?}", runner.run_value(&groups_of(3)).map_err(io::Error::other)?)?;
  writeln!(out, "grouped + map: {:?}", runner.run_value(&sums_of_groups_of(3)).map_err(io::Error::other)?)?;
  writeln!(out, "scan: {:?}", runner.run_value(&scan_running_total()).map_err(io::Error::other)?)?;
  writeln!(out, "mapConcat: {:?}", runner.run_value(&map_concat_duplicates()).map_err(io::Error::other)?)?;
  writeln!(out, "take: {:?}", runner.run_value(&take_first(3)).map_err(io::Error::other)?)
}

fn show_sinks(runner: &mut StreamRunner, out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "Sink.fold: {}", runner.run_value(&sum_in_sink()).map_err(io::Error::other)?)?;
  writeln!(out, "Sink.seq: {:?}", runner.run_value(&collect_in_sink()).map_err(io::Error::other)?)?;

  let (sender, numbers) = mpsc::channel();
  let graph = for_each_number(move |number| sender.send(number).expect("the receiver is alive"));
  let completion = runner.run(&graph).map_err(io::Error::other)?;
  for number in numbers.try_iter() {
    writeln!(out, "Sink.foreach: {number}")?;
  }
  writeln!(out, "Sink.foreach completed: {:?}", completion.value())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut runner = StreamRunner::start("StreamLinearOperators", Arc::new(ChannelBoundary::new()))?;
  show_operators(&mut runner, out)?;
  show_sinks(&mut runner, out)
}

fn main() -> io::Result<()> {
  run_example(run)
}
