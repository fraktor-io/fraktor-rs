// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/SinkFoldSpec.scala`.
//!
//! There is no `Sink::fold_while` factory yet. [`fold_while`] puts the sink together from the same two
//! stages as Pekko: `Flow[T].foldWhile(zero)(p)(f).toMat(Sink.head)(Keep.right)` (`Sink.scala:451-452`).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  operators::{basic_sources_sinks::SinkValue, AccumulateStage},
  traversal::Keep,
};

use super::{
  stage_blueprint::{await_result, head},
  stream_system::StreamSystem,
};

/// `Sink.foldWhile(zero)(p)(f)` of 32-bit elements into a 64-bit sum.
fn fold_while(
  zero: i64,
  p: impl Fn(&i64) -> bool + Send + Sync + 'static,
  f: impl Fn(&mut i64, i32) + Send + Sync + 'static,
) -> Sink<i32, SinkValue<i64>> {
  Flow::from_function(|element: i32| element)
    .via_stage(AccumulateStage::fold_while(zero, p, f))
    .to_mat(head(), Keep::right)
    .named("foldWhileSink")
}

/// sink.foldWhile must: works in happy path (`SinkFoldSpec.scala:28-32`).
#[test]
fn works_in_happy_path() {
  let mat = StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"));
  let sum = Source::from_vec((1..=10).collect())
    .run_with(&fold_while(0, |sum| *sum < 10, |sum, element| *sum += i64::from(element)), &mat)
    .expect("the stream runs");
  assert_eq!(await_result(&sum), 10);
}
