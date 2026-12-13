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

//! Port of `stream-tests/.../scaladsl/FlowBufferSpec.scala` (#1889).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::BufferOverflowError,
  operators::{BufferStage, FlowStage, OverflowStrategy},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

fn buffer(size: u32, strategy: OverflowStrategy) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(BufferStage::<i32>::new(size, strategy))
}

fn manual(size: u32, strategy: OverflowStrategy) -> LinearStreamProbe<i32, i32> {
  LinearStreamProbe::manual(vec![buffer(size, strategy)], &Attributes::none())
}

fn run_seq(operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>) -> Vec<i32> {
  LinearStreamProbe::<i32, i32>::from_elements((1..=1000).collect(), operators).run_to_seq().expect("completes")
}

#[test]
fn pass_elements_through_normally_in_backpressured_mode() {
  assert_eq!(run_seq(vec![buffer(100, OverflowStrategy::Backpressure)]), (1..=1000).collect::<Vec<_>>());
}

#[test]
fn pass_elements_through_normally_in_backpressured_mode_with_buffer_size_one() {
  assert_eq!(run_seq(vec![buffer(1, OverflowStrategy::Backpressure)]), (1..=1000).collect::<Vec<_>>());
}

#[test]
fn pass_elements_through_a_chain_of_backpressured_buffers_of_different_size() {
  let chain = [1, 10, 256, 1, 5, 128].into_iter().map(|size| buffer(size, OverflowStrategy::Backpressure)).collect();
  assert_eq!(run_seq(chain), (1..=1000).collect::<Vec<_>>());
}

#[test]
fn accept_elements_that_fit_in_the_buffer_while_downstream_is_silent() {
  let mut probe = manual(100, OverflowStrategy::Backpressure);
  for i in 1..=100 {
    probe.send_next(i);
  }
  for i in 1..=100 {
    probe.request_next(i);
  }
  probe.cancel(None);
}

#[test]
fn drop_head_elements_if_buffer_is_full_and_configured_so() {
  let mut probe = manual(100, OverflowStrategy::DropHead);
  for i in 1..=200 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  for i in 101..=200 {
    probe.request_next(i);
  }
  probe.request(1).expect_no_message();
  probe.send_next(-1);
  probe.request(1).expect_next(-1);
  probe.cancel(None);
}

#[test]
fn drop_tail_elements_if_buffer_is_full_and_configured_so() {
  let mut probe = manual(100, OverflowStrategy::DropTail);
  for i in 1..=200 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  for i in 1..=99 {
    probe.request_next(i);
  }
  probe.request_next(200);
  probe.request(1).expect_no_message();
  probe.send_next(-1);
  probe.request(1).expect_next(-1);
  probe.cancel(None);
}

#[test]
fn drop_all_elements_if_buffer_is_full_and_configured_so() {
  let mut probe = manual(100, OverflowStrategy::DropBuffer);
  for i in 1..=150 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  for i in 101..=150 {
    probe.request_next(i);
  }
  probe.request(1).expect_no_message();
  probe.send_next(-1);
  probe.request(1).expect_next(-1);
  probe.cancel(None);
}

#[test]
fn fail_upstream_if_buffer_is_full_and_configured_so() {
  let mut probe = manual(100, OverflowStrategy::Fail);
  for i in 1..=100 {
    probe.send_next(i);
  }
  for i in 1..=10 {
    probe.request_next(i);
  }
  for i in 101..=111 {
    probe.send_next(i);
  }
  probe.expect_cancellation();
  let error = probe.expect_error();
  assert_eq!(error.downcast_ref::<BufferOverflowError>(), Some(&BufferOverflowError::new(100)));
  assert_eq!(error.to_string(), "Buffer overflow (max capacity was: 100)!");
}

fn work_with_buffer_size_of_one(strategy: OverflowStrategy) {
  let mut probe = manual(1, strategy);
  for i in 1..=200 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  probe.request_next(200);
  probe.request(1).expect_no_message();
  probe.send_next(-1);
  probe.request(1).expect_next(-1);
  probe.cancel(None);
}

#[test]
fn work_with_strategy_if_buffer_size_of_one() {
  for strategy in [OverflowStrategy::DropHead, OverflowStrategy::DropTail, OverflowStrategy::DropBuffer] {
    work_with_buffer_size_of_one(strategy);
  }
}
