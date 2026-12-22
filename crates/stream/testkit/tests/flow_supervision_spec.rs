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
//! routed to the supervision decider (design §2.3).

extern crate fraktor_actor;

use std::sync::{Arc, LazyLock};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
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
  let operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> = vec![Arc::new(map)];
  LinearStreamProbe::<i32, i32>::from_elements(source_elements(), operators).run_to_seq().map_err(|e| e.to_string())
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
