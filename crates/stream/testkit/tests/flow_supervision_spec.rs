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

//! Port of `stream-tests/.../scaladsl/FlowSupervisionSpec.scala` (#1889).
//!
//! The default `map` keeps the Pekko signature: a panic is caught by the std `ExecutionHost` and
//! routed to the supervision decider (design §2.3). Pekko's `null` is `None`, which
//! `MapStage::new_optional` treats as `push` treats a `null` element.

extern crate fraktor_actor;

use std::{
  fmt::Debug,
  sync::{Arc, LazyLock},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{MessageStreamError, NullElementError, StreamError},
  operators::{FlowStage, MapStage},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

static FAILING_MAP: LazyLock<MapStage<i32, i32>> =
  LazyLock::new(|| MapStage::new(|n: i32| if n == 3 { panic!("simulated exc") } else { n }));

fn source_elements() -> Vec<i32> {
  (1..=5).chain(1..=5).collect()
}

fn run(map: MapStage<i32, i32>) -> Result<Vec<i32>, String> {
  run_elements(source_elements(), map).map_err(|e| e.to_string())
}

fn run_elements<T: Debug + PartialEq + Send + 'static>(
  elements: Vec<T>,
  map: MapStage<T, T>,
) -> Result<Vec<T>, StreamError> {
  let operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> = vec![Arc::new(map)];
  LinearStreamProbe::<T, T>::from_elements(elements, operators).run_to_seq()
}

#[test]
fn stop_and_complete_stream_with_failure_by_default() {
  assert_eq!(run(FAILING_MAP.clone()), Err(String::from("simulated exc")));
}

#[test]
fn support_resume() {
  let map = FAILING_MAP.clone().with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  assert_eq!(run(map), Ok(vec![1, 2, 4, 5, 1, 2, 4, 5]));
}

#[test]
fn support_restart() {
  let map = FAILING_MAP.clone().with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  assert_eq!(run(map), Ok(vec![1, 2, 4, 5, 1, 2, 4, 5]));
}

#[test]
fn complete_stream_with_npe_failure_when_null_is_emitted() {
  let map = MapStage::new_optional(|_: &str| None);
  let failure = run_elements(vec!["a", "b"], map).expect_err("the first null stops the stream");
  assert_eq!(failure.to_string(), "Element must not be null, rule 2.13");
  assert_eq!(failure.downcast_ref::<NullElementError>(), Some(&NullElementError));

  // Pekko intercepts a `NullPointerException`: the text alone does not make an error one.
  assert!(failure.downcast_ref::<MessageStreamError>().is_none());
  let same_text = StreamError::from_message(failure.to_string());
  assert!(same_text.downcast_ref::<NullElementError>().is_none());
}

#[test]
fn resume_stream_when_null_is_emitted() {
  let null_map = MapStage::new_optional(|elem: &str| if elem == "b" { None } else { Some(elem) })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  assert_eq!(run_elements(vec!["a", "b", "c"], null_map).expect("the null is dropped"), vec!["a", "c"]);
}
