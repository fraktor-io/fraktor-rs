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

//! Port of `stream-tests/.../scaladsl/FlowFoldWhileSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{dsl::Source, operators::AccumulateStage};

use crate::{
  stage_blueprint::{await_result, head},
  stream_system::StreamSystem,
};

/// `Source(1 to 10).foldWhile(zero)(p)(f).runWith(Sink.head).futureValue`.
fn fold_while<T: Clone + Send + Sync + 'static>(
  zero: T,
  p: impl Fn(&T) -> bool + Send + Sync + 'static,
  f: impl Fn(&mut T, i32) + Send + Sync + 'static,
) -> T {
  let mat = StreamSystem::start();
  let source = Source::from_vec((1..=10).collect()).via_stage(AccumulateStage::fold_while(zero, p, f));
  await_result(&source.run_with(&head(), &mat).expect("the stream runs"))
}

/// `FlowFoldWhileSpec.scala:22-27`.
#[test]
fn can_be_used_in_the_happy_path() {
  assert_eq!(fold_while(0, |sum| *sum < 10, |sum, element| *sum += element), 10);
}

/// `FlowFoldWhileSpec.scala:29-35`.
#[test]
fn can_be_used_to_implement_for_all() {
  let f = |any: i32| any < 5;
  assert!(!fold_while(true, |all| *all, move |all, element| *all = *all && f(element)));
}

/// `FlowFoldWhileSpec.scala:37-43`.
#[test]
fn can_be_used_to_implement_exists() {
  let f = |any: i32| any > 5;
  assert!(fold_while(false, |found| !*found, move |found, element| *found = *found || f(element)));
}
