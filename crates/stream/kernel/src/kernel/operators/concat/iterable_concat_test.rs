// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The supervision of an iterator behind an upstream (`IterableConcat.scala:67-102`, and the cases of
//! `FlowConcatSpec.scala` that begin with "honor supervision" and "fail when the inlined iterator throws").

extern crate fraktor_actor;

use alloc::{boxed::Box, string::ToString, vec, vec::Vec};
use core::iter;

use super::{ElementIter, ElementIterFactory, IterableConcat};
use crate::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  stage::MaterializationEnv,
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::Keep,
};

const LIMIT: usize = 1000;

type Factory = Box<dyn Fn() -> ElementIter<i32> + Send + Sync>;

/// Runs `Source.single(0)` with the iterators that `create` makes for the calls 1, 2 and so on behind it, and
/// returns what `Sink.seq` gets and the number of calls.
fn run(
  decider: SupervisionDecider,
  create: impl Fn(usize) -> ElementIter<i32> + Send + Sync + 'static,
) -> (Result<Vec<i32>, StreamError>, usize) {
  let calls = Arc::new(LockCell::new(0));
  let counted = calls.clone();
  let factory: Factory = Box::new(move || {
    let call = counted.with(|calls| {
      *calls += 1;
      *calls
    });
    create(call)
  });
  let factory: ElementIterFactory<i32> = Arc::from(factory);
  let graph = Source::single(0)
    .via_stage(IterableConcat::new(factory))
    .to_mat(Sink::seq(), Keep::right)
    .under(&Attributes::supervision_strategy(decider))
    .closed()
    .expect("a closed graph");
  let (mut graph, elements) = graph.materialize(&MaterializationEnv::empty()).expect("a materialized graph");
  graph.init();
  graph.execute(LIMIT);
  let calls = calls.with(|calls| *calls);
  (elements.value().expect("the stream is over"), calls)
}

/// The elements of `range` without the ones in `broken`, at which the iterator panics.
fn breaking(range: impl Iterator<Item = i32> + Send + 'static, broken: Vec<i32>) -> ElementIter<i32> {
  Box::new(range.inspect(move |element| assert!(!broken.contains(element), "iterator-boom")))
}

fn assert_failed(seen: (Result<Vec<i32>, StreamError>, usize), message: &str, calls: usize) {
  let error = seen.0.expect_err("a failure");
  assert!(error.to_string().contains(message), "{error}");
  assert_eq!(seen.1, calls);
}

#[test]
fn stop_fails_the_stage_when_the_iterator_panics() {
  assert_failed(run(SupervisionDecider::stopping(), |_| breaking(1..=3, vec![2])), "iterator-boom", 1);
}

#[test]
fn resume_goes_on_behind_every_element_at_which_the_iterator_panics() {
  let (elements, calls) = run(SupervisionDecider::resuming(), |_| breaking(1..=6, vec![3, 4, 6]));
  assert_eq!(elements.expect("elements"), [0, 1, 2, 5]);
  assert_eq!(calls, 1);
}

#[test]
fn restart_goes_on_with_a_new_iterator() {
  let (elements, calls) = run(SupervisionDecider::restarting(), |call| match call {
    | 1 => breaking(1..=3, vec![2]),
    | 2 => breaking(4..=5, vec![4]),
    | _ => breaking(6..=7, vec![]),
  });
  assert_eq!(elements.expect("elements"), [0, 1, 6, 7]);
  assert_eq!(calls, 3);
}

#[test]
fn restart_fails_the_stage_when_there_is_no_new_iterator() {
  let seen = run(SupervisionDecider::restarting(), |call| match call {
    | 1 => breaking(1..=3, vec![2]),
    | _ => panic!("no second iterator"),
  });
  assert_failed(seen, "no second iterator", 2);
}

#[test]
fn stop_fails_the_stage_when_the_iterator_cannot_be_created() {
  assert_failed(run(SupervisionDecider::stopping(), |_| panic!("no iterator")), "no iterator", 1);
}

#[test]
fn resume_completes_the_stage_when_the_iterator_cannot_be_created() {
  let (elements, calls) = run(SupervisionDecider::resuming(), |_| panic!("no iterator"));
  assert_eq!(elements.expect("elements"), [0]);
  assert_eq!(calls, 1);
}

#[test]
fn restart_creates_the_iterator_a_second_time_and_no_third() {
  let (elements, calls) = run(SupervisionDecider::restarting(), |call| {
    assert_ne!(call, 1, "no first iterator");
    breaking(1..=2, vec![])
  });
  assert_eq!((elements.expect("elements"), calls), (vec![0, 1, 2], 2));

  let seen = run(SupervisionDecider::restarting(), |call| panic!("no iterator {call}"));
  assert_failed(seen, "no iterator 2", 2);
}

/// An iterator without elements, and one that does not know that it has given its last one.
#[test]
fn the_stage_completes_when_the_iterator_ends() {
  let (elements, _) = run(SupervisionDecider::stopping(), |_| Box::new(iter::empty()));
  assert_eq!(elements.expect("elements"), [0]);
  let (elements, _) = run(SupervisionDecider::stopping(), |_| Box::new((1..=2).filter(|_| true)));
  assert_eq!(elements.expect("elements"), [0, 1, 2]);
}
