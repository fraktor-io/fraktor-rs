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

//! Ports of the specs of the operators that group, slide over, or cut off the elements of a stream
//! (`stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/`), and what they share.

mod flow_drop_while_spec;
mod flow_drop_within_spec;
mod flow_grouped_spec;
mod flow_sliding_spec;
mod flow_take_while_spec;
mod flow_take_within_spec;
mod take_while_test;

use std::{
  collections::hash_map::RandomState,
  hash::{BuildHasher, Hasher},
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{async_time::FlowWithContext, dsl::Flow, traversal::NotUsed};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::stream_test_kit_spec::dilated;

pub(crate) type UnitContextFlow = FlowWithContext<i32, i32, ()>;

/// `Flow[Int]` with the operator that `append` adds.
///
/// `takeWithin`, `dropWithin` and `dropWhile` are operators of `FlowWithContext` only, so each element
/// carries an empty context through the operator (as in `flow_join_spec.rs`).
pub(crate) fn with_operator(append: impl FnOnce(UnitContextFlow) -> UnitContextFlow) -> Flow<i32, i32, NotUsed> {
  let flow = append(FlowWithContext::as_source_with_context(|_: &i32| ()));
  flow.as_flow().via(Flow::from_function(|(element, ())| element))
}

/// `expectNoMessage(duration)`: nothing arrives for the dilated `duration`.
///
/// `TestSubscriber::expect_no_message` looks only at what has already arrived.
pub(crate) fn expect_no_message_for<T: Send + 'static>(probe: &TestSubscriber<T>, duration: Duration) {
  sleep(dilated(duration));
  probe.expect_no_message();
}

fn random_u64() -> u64 {
  RandomState::new().build_hasher().finish()
}

/// `Gen.choose(low, high)`: a random number of the closed range.
fn choose(low: usize, high: usize) -> usize {
  low + (random_u64() % (high - low + 1) as u64) as usize
}
