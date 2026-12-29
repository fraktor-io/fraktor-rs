// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowPrependSpec.scala` (Pekko v2.0.0).
//!
//! The original prints the elements and asserts nothing. These cases also check the order that its comments
//! promise (`FlowPrependSpec.scala:36,46`).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  graph_ops::{junction::Concat, GraphFlow},
  shape::FlowShape,
  traversal::NotUsed,
};

use crate::{side_sink::SideSink, stage_blueprint::await_some, stream_system::StreamSystem};

type Name = &'static str;

fn ladies() -> Source<Name> {
  Source::from_vec(vec!["Emma", "Emily"])
}

fn gentlemen() -> Source<Name> {
  Source::from_vec(vec!["Liam", "William"])
}

/// `Flow.prependLazy(that)`: a `Concat` without detached inputs, whose first inlet takes `that`
/// (`Flow.scala:3806-3813,3835-3836`).
fn prepend_lazy(that: Source<Name>) -> Flow<Name, Name, NotUsed> {
  Flow::from_graph(GraphFlow::new(move |builder| {
    let (first, value) = that.graph().add_to(builder)?;
    builder.discard(value)?;
    let concat = builder.add(Concat::<Name>::new(2).expect("two inlets"));
    builder.connect(first, concat.inlets()[0])?;
    Ok((FlowShape::new(concat.inlets()[1], concat.outlet()), builder.not_used()))
  }))
}

/// `source.runWith(Sink.foreach(println))`, which keeps the elements instead of printing them.
fn expect_ladies_first(source: &Source<Name>) {
  let mat = StreamSystem::start();
  let printed = SideSink::new();
  let done = source.run_with(&printed.sink(), &mat).expect("the stream runs");
  await_some("the end of the stream", || done.value()).expect("the stream completes");
  assert_eq!(printed.await_received(|_| true), ["Emma", "Emily", "Liam", "William"]);
}

/// An Prepend flow should: work in entrance example (`FlowPrependSpec.scala:30-38`).
#[test]
fn work_in_entrance_example() {
  expect_ladies_first(&gentlemen().via(Flow::prepend(ladies())));
}

/// An Prepend flow should: work in lazy entrance example (`FlowPrependSpec.scala:40-48`).
#[test]
fn work_in_lazy_entrance_example() {
  expect_ladies_first(&gentlemen().via(prepend_lazy(ladies())));
}
