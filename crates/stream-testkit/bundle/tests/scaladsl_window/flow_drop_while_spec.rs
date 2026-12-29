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

//! Port of `stream-tests/.../scaladsl/FlowDropWhileSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::TestSink;

use super::with_operator;
use crate::stream_system::StreamSystem;

fn drop_while(p: impl Fn(i32) -> bool + Send + Sync + 'static) -> Flow<i32, i32, NotUsed> {
  with_operator(|flow| flow.drop_while(move |element| p(*element)))
}

/// `FlowDropWhileSpec.scala:27-29`.
#[test]
fn drop_while_predicate_is_true() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![1, 2, 3, 4]).via(drop_while(|a| a < 3));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(2).expect_next(3).expect_next(4).expect_complete();
}

/// `FlowDropWhileSpec.scala:31-33`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(Vec::new()).via(drop_while(|a| a < 2));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_complete();
}

/// `FlowDropWhileSpec.scala:35-42`.
#[test]
fn continue_if_error() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![1, 2, 3, 4])
    .via(drop_while(|a| if a < 3 { true } else { panic!("TE") }))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_complete();
}

/// `FlowDropWhileSpec.scala:44-56`.
#[test]
fn restart_with_strategy() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![1, 2, 3, 4])
    .via(drop_while(|a| match a {
      | 1 | 3 => true,
      | 4 => false,
      | _ => panic!("TE"),
    }))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(1).expect_next(4).expect_complete();
}
