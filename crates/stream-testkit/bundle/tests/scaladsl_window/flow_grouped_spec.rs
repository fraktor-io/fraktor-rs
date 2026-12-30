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

//! Port of `stream-tests/.../scaladsl/FlowGroupedSpec.scala`.
//!
//! `grouped(n)` is `GroupedWeighted(n, oneLong)` (`Flow.scala:1839-1840`), so the stage under test is
//! `GroupedWeightedStage` with the cost 1.

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  operators::{windowing::GroupedWeightedStage, FlowStage},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{Script, ScriptRunner};

use super::{choose, random_u64};

/// `TestConfig.numberOfTestsToRun` (`TestConfig.scala:17`).
const RANDOM_TESTS: usize = 10;

type Phase = (Vec<i32>, Vec<Vec<i32>>);

/// `randomTest(n)`: `n` random elements that come out as one group (`FlowGroupedSpec.scala:28-29`).
fn random_test(n: usize) -> Phase {
  let elements: Vec<i32> = (0..n).map(|_| random_u64() as i32).collect();
  (elements.clone(), vec![elements])
}

fn grouped(n: usize) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  vec![Arc::new(GroupedWeightedStage::<i32>::try_new(n as i64, |_| 1).expect("a positive size"))]
}

/// `FlowGroupedSpec.scala:31-38`.
#[test]
fn group_evenly() {
  let test_len = choose(1, 15);
  for _ in 0..RANDOM_TESTS {
    let script = Script::new((0..RANDOM_TESTS).map(|_| random_test(test_len)));
    ScriptRunner::run_script(script, grouped(test_len));
  }
}

/// `FlowGroupedSpec.scala:40-47`.
#[test]
fn group_with_rest() {
  let test_len = choose(1, 15);
  for _ in 0..RANDOM_TESTS {
    let phases = (0..RANDOM_TESTS).map(|_| random_test(test_len)).chain([random_test(1)]);
    ScriptRunner::run_script(Script::new(phases), grouped(test_len));
  }
}
