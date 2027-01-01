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
extern crate std;

use alloc::{boxed::Box, string::ToString, vec, vec::Vec};
use core::{error::Error, fmt, iter};
use std::{panic::panic_any, thread};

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

/// What `Sink.seq` gets, and the number of calls of the function that creates the iterators.
type Seen = (Result<Vec<i32>, StreamError>, usize);

type Factory = Box<dyn Fn() -> ElementIter<i32> + Send + Sync>;

/// Runs `Source.single(0)` with the iterators that `create` makes for the calls 1, 2 and so on behind it, and
/// returns what `Sink.seq` gets and the number of calls.
fn run(decider: SupervisionDecider, create: impl Fn(usize) -> ElementIter<i32> + Send + Sync + 'static) -> Seen {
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

fn assert_failed(seen: Seen, message: &str, calls: usize) {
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

/// An error of the user whose destructor panics, and writes down whether another panic was unwinding.
struct Brittle(Arc<LockCell<Vec<bool>>>);

impl fmt::Debug for Brittle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Brittle")
  }
}

impl fmt::Display for Brittle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a brittle error")
  }
}

impl Error for Brittle {}

impl Drop for Brittle {
  fn drop(&mut self) {
    let met = thread::panicking();
    self.0.with(|releases| releases.push(met));
    assert!(met, "the destructor of the error");
  }
}

/// Runs the stage with a first iterator that cannot be created because of a brittle error, and returns how often the
/// error was released, and whether that met another panic.
fn run_without_first(decider: SupervisionDecider) -> (Seen, Vec<bool>) {
  let releases = Arc::new(LockCell::new(Vec::new()));
  let seen = releases.clone();
  let result = run(decider, move |call| match call {
    | 1 => panic_any(StreamError::from_error(Brittle(seen.clone()))),
    | _ => breaking(1..=2, vec![]),
  });
  (result, releases.with(|releases| releases.clone()))
}

/// The error of the creation is released by itself, and the supervision goes on as it does with any other error
/// (`IterableConcat.scala:84-94`).
#[test]
fn a_brittle_error_of_the_creation_does_not_change_the_supervision() {
  let ((elements, calls), releases) = run_without_first(SupervisionDecider::resuming());
  assert_eq!((elements.expect("elements"), calls, releases), (vec![0], 1, vec![false]));
  let ((elements, calls), releases) = run_without_first(SupervisionDecider::restarting());
  assert_eq!((elements.expect("elements"), calls, releases), (vec![0, 1, 2], 2, vec![false]));
}

/// A decider that throws fails the stage with its own exception (`IterableConcat.scala:84-94`,
/// `GraphInterpreter.scala:454-472`). The destructor of the error does not meet that panic.
#[test]
fn the_panic_of_the_decider_does_not_meet_a_brittle_error_of_the_creation() {
  let (seen, releases) = run_without_first(SupervisionDecider::new(|_| panic!("the decider")));
  assert_failed(seen, "the decider", 1);
  assert_eq!(releases, [false]);
}
