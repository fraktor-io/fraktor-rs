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

//! Port of `stream-tests/.../scaladsl/FlowGroupedAdjacentByWeightedSpec.scala` (Pekko v2.0.0).
//!
//! `Flow` has neither operator yet, so [`grouped_adjacent_by`] and [`grouped_adjacent_by_weighted`] run the stage
//! as `Flow.scala:1880-1881,1903-1904` does.
//!
//! Three cases expect the very error of a user function (`:99-107`, `:109-116`, `:141-149`). Their functions return it
//! to `GroupedAdjacentByWeightedStage::try_new` (`docs/design/stream-port-plan.md`), because a panic with a text keeps
//! only that text.

extern crate fraktor_actor;

use std::{error::Error, fmt, fmt::Debug};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  error::StreamError,
  operators::windowing::GroupedAdjacentByWeightedStage,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink};

use super::{interpreter_spec::typed, stream_system::StreamSystem};

/// `Long.MaxValue`.
const LONG_MAX: u64 = i64::MAX as u64;

/// `StreamSpec("pekko.stream.materializer.initial-input-buffer-size = 2")`
/// (`FlowGroupedAdjacentByWeightedSpec.scala:25-27`). The maximum stays at the 16 of `reference.conf:18`.
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

fn grouped_adjacent_by_weighted<T: Send + 'static, K: PartialEq + Send + 'static>(
  key: impl Fn(&T) -> K + Send + Sync + 'static,
  max_weight: u64,
  cost: impl Fn(&T) -> u64 + Send + Sync + 'static,
) -> Flow<T, Vec<T>, NotUsed> {
  typed(GroupedAdjacentByWeightedStage::new(key, max_weight, cost))
}

fn grouped_adjacent_by<T: Send + 'static, K: PartialEq + Send + 'static>(
  key: impl Fn(&T) -> K + Send + Sync + 'static,
) -> Flow<T, Vec<T>, NotUsed> {
  grouped_adjacent_by_weighted(key, LONG_MAX, |_| 1)
}

/// `RuntimeException`, which the functions throw.
#[derive(Debug)]
struct RuntimeException(&'static str);

impl fmt::Display for RuntimeException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeException {}

/// `groupedAdjacentByWeighted(_ => "k", 2)(elem => if (elem == 2) throw ex else 1L)`.
fn cost_raises_on_two(ex: &StreamError) -> Flow<i32, Vec<i32>, NotUsed> {
  let ex = ex.clone();
  let cost = move |elem: &i32| if *elem == 2 { Err(ex.clone()) } else { Ok(1) };
  typed(GroupedAdjacentByWeightedStage::try_new(|_: &i32| Ok("k"), 2, cost))
}

/// `groupedAdjacentBy(elem => if (elem == 2) throw ex else elem)`, with an `Err` for `throw`.
fn key_raises_on_two(ex: &StreamError) -> Flow<i32, Vec<i32>, NotUsed> {
  let ex = ex.clone();
  let key = move |elem: &i32| if *elem == 2 { Err(ex.clone()) } else { Ok(*elem) };
  typed(GroupedAdjacentByWeightedStage::try_new(key, LONG_MAX, |_: &i32| Ok(1)))
}

fn words(elements: &[&'static str]) -> Source<&'static str> {
  Source::from_vec(elements.to_vec())
}

/// `_.head`.
fn leading_char(word: &&'static str) -> Option<char> {
  word.chars().next()
}

/// One group for all elements, at most two in it, and a cost function that throws for `failing`.
fn cost_fails_on(failing: i32) -> Flow<i32, Vec<i32>, NotUsed> {
  grouped_adjacent_by_weighted(
    |_| "k",
    2,
    move |elem| {
      assert!(*elem != failing, "cost boom");
      1
    },
  )
}

/// `groupedAdjacentBy(elem => if (elem == 2) throw ex else elem)`.
fn key_fails_on_two() -> Flow<i32, Vec<i32>, NotUsed> {
  grouped_adjacent_by(|elem: &i32| {
    assert!(*elem != 2, "key boom");
    *elem
  })
}

fn supervised<T: Send + 'static>(source: Source<T>, decider: SupervisionDecider) -> Source<T> {
  source.with_attributes(Attributes::supervision_strategy(decider))
}

/// `source.runWith(TestSink()).request(demand).expectNext(..).expectComplete()`.
fn expect_groups<T, const N: usize>(source: &Source<Vec<T>>, demand: i64, expected: [Vec<T>; N])
where
  T: Debug + PartialEq + Send + 'static,
{
  let mat = stream_system();
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(demand).expect_next_n_elements(expected).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `source.runWith(TestSink()).request(10).expectError(ex)`.
fn expect_failure(source: &Source<Vec<i32>>, ex: &StreamError) {
  let mat = stream_system();
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  let error = probe.request(10).expect_error();
  assert!(error.same_instance(ex), "expected the instance that was raised, got another one: {error:?}");
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// A GroupedAdjacentByWeighted must: produce no group when source is empty
/// (`FlowGroupedAdjacentByWeightedSpec.scala:30-36`).
#[test]
fn produce_no_group_when_source_is_empty() {
  expect_groups(&words(&[]).via(grouped_adjacent_by(|word| *word)), 1, []);
}

/// A GroupedAdjacentByWeighted must: group adjacent elements by predicate
/// (`FlowGroupedAdjacentByWeightedSpec.scala:38-48`).
#[test]
fn group_adjacent_elements_by_predicate() {
  let source = words(&["a", "a", "b", "b", "c", "c"]).via(grouped_adjacent_by(|word| *word));
  expect_groups(&source, 6, [vec!["a", "a"], vec!["b", "b"], vec!["c", "c"]]);
}

/// A GroupedAdjacentByWeighted must: group adjust elements by leading char
/// (`FlowGroupedAdjacentByWeightedSpec.scala:50-60`).
#[test]
fn group_adjust_elements_by_leading_char() {
  let source = words(&["Hello", "Hi", "Greetings", "Hey"]).via(grouped_adjacent_by(leading_char));
  expect_groups(&source, 4, [vec!["Hello", "Hi"], vec!["Greetings"], vec!["Hey"]]);
}

/// A GroupedAdjacentByWeighted must: be able to act like bufferUntilChanged
/// (`FlowGroupedAdjacentByWeightedSpec.scala:62-72`).
#[test]
fn be_able_to_act_like_buffer_until_changed() {
  let source = Source::from_vec(vec![1, 1, 2, 2, 3, 3, 1]).via(grouped_adjacent_by(|elem| *elem));
  expect_groups(&source, 7, [vec![1, 1], vec![2, 2], vec![3, 3], vec![1]]);
}

/// A GroupedAdjacentByWeighted must: Be able to limit the chunk size
/// (`FlowGroupedAdjacentByWeightedSpec.scala:74-84`).
#[test]
fn be_able_to_limit_the_chunk_size() {
  let limited = grouped_adjacent_by_weighted(leading_char, 2, |_| 1);
  let source = words(&["Hello", "Hi", "Hey", "Greetings", "Hey"]).via(limited);
  expect_groups(&source, 5, [vec!["Hello", "Hi"], vec!["Hey"], vec!["Greetings"], vec!["Hey"]]);
}

/// A GroupedAdjacentByWeighted must: Be able to handle single heavy weighted element
/// (`FlowGroupedAdjacentByWeightedSpec.scala:86-97`).
#[test]
fn be_able_to_handle_single_heavy_weighted_element() {
  let weighted = grouped_adjacent_by_weighted(leading_char, 4, |word| word.len() as u64);
  let source = words(&["Hello", "HiHi", "Hi", "Hi", "Greetings", "Hey"]).via(weighted);
  expect_groups(&source, 6, [vec!["Hello"], vec!["HiHi"], vec!["Hi", "Hi"], vec!["Greetings"], vec!["Hey"]]);
}

/// A GroupedAdjacentByWeighted must: fail when costFn throws and supervision decides to stop
/// (`FlowGroupedAdjacentByWeightedSpec.scala:99-107`).
#[test]
fn fail_when_cost_fn_throws_and_supervision_decides_to_stop() {
  let ex = StreamError::from_error(RuntimeException("cost boom"));
  let source = Source::from_vec(vec![1, 2, 3]).via(cost_raises_on_two(&ex));
  expect_failure(&supervised(source, SupervisionDecider::stopping()), &ex);
}

/// A GroupedAdjacentByWeighted must: fail when costFn throws with default supervision strategy
/// (`FlowGroupedAdjacentByWeightedSpec.scala:109-116`).
#[test]
fn fail_when_cost_fn_throws_with_default_supervision_strategy() {
  let ex = StreamError::from_error(RuntimeException("cost boom"));
  expect_failure(&Source::from_vec(vec![1, 2, 3]).via(cost_raises_on_two(&ex)), &ex);
}

/// A GroupedAdjacentByWeighted must: resume when costFn throws and keep surrounding groups
/// (`FlowGroupedAdjacentByWeightedSpec.scala:118-128`).
#[test]
fn resume_when_cost_fn_throws_and_keep_surrounding_groups() {
  let source = Source::from_vec(vec![1, 2, 3, 4, 5]).via(cost_fails_on(3));
  expect_groups(&supervised(source, SupervisionDecider::resuming()), 10, [vec![1, 2], vec![4, 5]]);
}

/// A GroupedAdjacentByWeighted must: restart when costFn throws and drop current in-progress group
/// (`FlowGroupedAdjacentByWeightedSpec.scala:130-139`).
#[test]
fn restart_when_cost_fn_throws_and_drop_current_in_progress_group() {
  let source = Source::from_vec(vec![1, 2, 3, 4, 5]).via(cost_fails_on(3));
  expect_groups(&supervised(source, SupervisionDecider::restarting()), 10, [vec![4, 5]]);
}

/// A GroupedAdjacentByWeighted must: fail when groupedAdjacentBy key function throws and supervision decides to stop
/// (`FlowGroupedAdjacentByWeightedSpec.scala:141-149`).
#[test]
fn fail_when_grouped_adjacent_by_key_function_throws_and_supervision_decides_to_stop() {
  let ex = StreamError::from_error(RuntimeException("key boom"));
  let source = Source::from_vec(vec![1, 1, 2, 3]).via(key_raises_on_two(&ex));
  expect_failure(&supervised(source, SupervisionDecider::stopping()), &ex);
}

/// A GroupedAdjacentByWeighted must: resume when groupedAdjacentBy key function throws and skip offending elements
/// (`FlowGroupedAdjacentByWeightedSpec.scala:151-161`).
#[test]
fn resume_when_grouped_adjacent_by_key_function_throws_and_skip_offending_elements() {
  let source = Source::from_vec(vec![1, 1, 2, 2, 3, 3]).via(key_fails_on_two());
  expect_groups(&supervised(source, SupervisionDecider::resuming()), 10, [vec![1, 1], vec![3, 3]]);
}

/// A GroupedAdjacentByWeighted must: resume when the key function throws on the last element and flush the kept group
/// at completion (`FlowGroupedAdjacentByWeightedSpec.scala:163-172`).
#[test]
fn resume_when_the_key_function_throws_on_the_last_element_and_flush_the_kept_group_at_completion() {
  let source = Source::from_vec(vec![1, 1, 2]).via(key_fails_on_two());
  expect_groups(&supervised(source, SupervisionDecider::resuming()), 10, [vec![1, 1]]);
}

/// A GroupedAdjacentByWeighted must: restart when groupedAdjacentBy key function throws and drop current group
/// (`FlowGroupedAdjacentByWeightedSpec.scala:174-183`).
#[test]
fn restart_when_grouped_adjacent_by_key_function_throws_and_drop_current_group() {
  let source = Source::from_vec(vec![1, 1, 2, 2, 3, 3]).via(key_fails_on_two());
  expect_groups(&supervised(source, SupervisionDecider::restarting()), 10, [vec![3, 3]]);
}
