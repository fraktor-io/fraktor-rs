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

//! What `splitAfter` does with an element that finds no substream (`Split.onPush`,
//! `StreamOfStreams.scala:642-655`, #3623). No case of `FlowSplitAfterSpec` covers it.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  boundary::Subscription,
  dsl::Source,
  substream::{source::SubSource, SplitStage},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{
  expect_cancellation, expect_quiet, expect_te, one_to, published, start_system, supervised, throw_at_three,
  StreamPuppet,
};
use crate::{
  fusing_spec::{flat_map_merge, source_of},
  stream_system::StreamSystem,
};

/// `source.splitAfter(...)` under `resumingDecider`, whose substreams go to a probe as they are.
struct Splitting {
  system: StreamSystem,
  upstream: Arc<TestPublisher<i32>>,
  substreams: Arc<TestSubscriber<SubSource<i32>>>,
  demand: Arc<dyn Subscription>,
}

impl Splitting {
  fn start(split: SplitStage<i32>) -> Self {
    let system = start_system();
    let upstream = TestPublisher::manual_probe();
    let split = Source::from_publisher(upstream.clone()).via_stage(split);
    let (substreams, demand) = published(&split.with_attributes(supervised(SupervisionDecider::resuming())), &system);
    upstream.expect_subscription();
    Self { system, upstream, substreams, demand }
  }

  fn request(&self, substreams: i64) {
    self.demand.request(substreams).expect("request");
  }

  fn next_puppet(&self) -> StreamPuppet {
    let substream = self.substreams.expect_next_pf(|substream| Some(substream.clone()));
    let puppet = StreamPuppet::run(&source_of(substream), &self.system);
    puppet.request(10);
    puppet
  }
}

/// The predicate runs outside any `try` (`:646`), so nobody asks the decider.
#[test]
fn a_throw_on_the_first_element_fails_the_stream_although_the_decider_resumes() {
  let stream = Splitting::start(SplitStage::after(|element| throw_at_three(*element)));
  stream.request(10);
  stream.upstream.send_next(3);
  expect_te(&stream.substreams);
  expect_cancellation(&stream.upstream);
}

/// A panic of the predicate is the exception of Rust, and takes the same way.
#[test]
fn a_panic_on_the_first_element_fails_the_stream_although_the_decider_resumes() {
  let stream = Splitting::start(SplitStage::after(|element| {
    assert_ne!(*element, 3, "the predicate panicked");
    Ok(false)
  }));
  stream.request(10);
  stream.upstream.send_next(3);
  let error = stream.substreams.expect_error();
  assert!(error.to_string().contains("the predicate panicked"), "{error}");
  expect_cancellation(&stream.upstream);
}

/// The substream behind `Source.single` has a handler that asks the decider (`:729-754`).
#[test]
fn a_throw_on_the_first_element_of_an_open_substream_is_resumed() {
  let stream = Splitting::start(SplitStage::after(|element| throw_at_three(*element)));
  stream.request(10);
  stream.upstream.send_next(6);
  let single = stream.next_puppet();
  single.expect_next(6);
  single.expect_complete();
  let next = stream.next_puppet();
  stream.upstream.send_next(3);
  stream.upstream.send_next(4);
  next.expect_next(4);
}

/// `handOver` opens an empty substream behind `Source.single(1)`, and the next demand takes it
/// (`:646-654`, `:662-681`, `:630-635`).
#[test]
fn the_next_substream_opens_before_its_first_element_arrives() {
  let stream = Splitting::start(SplitStage::after(|_| Ok(true)));
  stream.request(2);
  stream.upstream.send_next(1);
  let single = stream.next_puppet();
  single.expect_next(1);
  single.expect_complete();
  let next = stream.next_puppet();
  expect_quiet(&next.probe);
  stream.upstream.send_next(2);
  next.expect_next(2);
  next.expect_complete();
}

/// `push(out, Source.single(elem))` needs demand. `concatSubstreams` gives none before the substream
/// ends, and by then the stage has already pulled the next element, so Pekko fails this stream.
#[test]
fn an_element_that_splits_without_demand_fails_the_stream() {
  let system = start_system();
  let concatenated = one_to(5).via_stage(SplitStage::after(|_| Ok(true))).via(flat_map_merge(1, source_of));
  let (probe, demand) = published(&concatenated, &system);
  demand.request(10).expect("request");
  probe.expect_next(1);
  let error = probe.expect_error();
  assert!(error.to_string().contains("CannotPush"), "{error}");
}
