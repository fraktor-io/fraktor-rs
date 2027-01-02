// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs the graphs of the stream linear operators cookbook example and checks the elements they deliver.

use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_examples::{
  stream_linear_operators_cookbook::{
    collect_in_sink, fold_histogram, for_each_number, groups_of, map_concat_duplicates, map_to_text,
    scan_running_total, sum_in_sink, sums_of_groups_of, take_first, words_longer_than, Histogram,
  },
  stream_support::StreamRunner,
};

fn runner() -> StreamRunner {
  StreamRunner::start("stream-linear-operators-test", Arc::new(ChannelBoundary::new())).expect("stream runner")
}

#[test]
fn map_transforms_each_element() {
  let expected: Vec<String> = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"].map(String::from).to_vec();
  assert_eq!(runner().run_value(&map_to_text()).expect("texts"), expected);
}

#[test]
fn filter_keeps_only_the_elements_that_match() {
  let mut runner = runner();
  let long_words = runner.run_value(&words_longer_than(6)).expect("long words");
  assert_eq!(long_words, ["consectetur", "adipiscing", "eiusmod", "incididunt"]);
  // The predicate decides: with a limit of 10 only one word is long enough, and with 11 none is.
  assert_eq!(runner.run_value(&words_longer_than(10)).expect("longest word"), ["consectetur"]);
  assert_eq!(runner.run_value(&words_longer_than(11)).expect("no word"), Vec::<&str>::new());
}

#[test]
fn fold_emits_only_the_final_histogram() {
  assert_eq!(runner().run_value(&fold_histogram()).expect("histogram"), [Histogram { low: 99, high: 51 }]);
}

#[test]
fn grouped_emits_a_shorter_last_group() {
  let mut runner = runner();
  assert_eq!(runner.run_value(&groups_of(3)).expect("groups"), [vec![1, 2, 3], vec![4, 5, 6], vec![7]]);
  assert_eq!(runner.run_value(&sums_of_groups_of(3)).expect("sums"), [6, 15, 7]);
  // A group size that divides the input evenly leaves no short group.
  assert_eq!(runner.run_value(&groups_of(7)).expect("one group"), [vec![1, 2, 3, 4, 5, 6, 7]]);
}

#[test]
fn scan_emits_the_start_value_and_each_total() {
  assert_eq!(runner().run_value(&scan_running_total()).expect("totals"), [0, 1, 3, 6, 10, 15]);
}

#[test]
fn map_concat_emits_all_results_of_each_element_in_order() {
  assert_eq!(runner().run_value(&map_concat_duplicates()).expect("duplicates"), [1, 1, 2, 2, 3, 3]);
}

#[test]
fn take_completes_after_the_given_number_of_elements() {
  let mut runner = runner();
  assert_eq!(runner.run_value(&take_first(3)).expect("three"), [1, 2, 3]);
  assert_eq!(runner.run_value(&take_first(0)).expect("none"), Vec::<i32>::new());
  assert_eq!(runner.run_value(&take_first(9)).expect("all"), [1, 2, 3, 4, 5]);
}

#[test]
fn value_sinks_materialize_a_fresh_result_for_each_run() {
  let mut runner = runner();
  let sum = sum_in_sink();
  assert_eq!(runner.run_value(&sum).expect("first sum"), 5050);
  assert_eq!(runner.run_value(&sum).expect("second sum"), 5050);
  let all = collect_in_sink();
  assert_eq!(runner.run_value(&all).expect("first list"), [1, 2, 3, 4, 5]);
  assert_eq!(runner.run_value(&all).expect("second list"), [1, 2, 3, 4, 5]);
}

#[test]
fn foreach_calls_the_function_in_order_and_then_completes() {
  let (sender, numbers) = mpsc::channel();
  let graph = for_each_number(move |number| sender.send(number).expect("receiver"));
  let completion = runner().run(&graph).expect("materialized");
  assert!(matches!(completion.value(), Some(Ok(()))), "outcome: {:?}", completion.value());
  assert_eq!(numbers.try_iter().collect::<Vec<_>>(), [1, 2, 3]);
}
