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

//! Port of `stream-tests/.../scaladsl/FlowConflateSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt, sync::Arc};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  operators::{BatchStage, BufferStage, FlowStage, OverflowStrategy},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

fn conflate_with_seed() -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(BatchStage::conflate_with_seed(|i: i32| i, |sum: &mut i32, i| *sum += i))
}

fn conflate() -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(BatchStage::<i32, i32>::conflate(|sum: &mut i32, i| *sum += i))
}

fn manual(operator: Arc<dyn FlowStage<Mat = NotUsed>>) -> LinearStreamProbe<i32, i32> {
  LinearStreamProbe::manual(vec![operator], &Attributes::none())
}

fn pass_through(operator: Arc<dyn FlowStage<Mat = NotUsed>>) {
  let mut probe = manual(operator);
  for i in 1..=100 {
    probe.request(1);
    probe.send_next(i);
    probe.expect_next(i);
  }
  probe.cancel(None);
}

fn conflate_while_silent(operator: Arc<dyn FlowStage<Mat = NotUsed>>) {
  let mut probe = manual(operator);
  for i in 1..=100 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  probe.request(1).expect_next(5050);
  probe.cancel(None);
}

/// `Source(1 to 1000)` through `operator` to a receiver that repeats `pauses`: it lets that many elements arrive, and
/// then it asks for one. A receiver that does not pause gets the next element alone. Returns how many elements
/// `operator` still holds when the source completes.
fn run_at_a_variable_rate(operator: Arc<dyn FlowStage<Mat = NotUsed>>, pauses: &[usize]) -> usize {
  let mut probe = manual(operator);
  let mut source = 1..=1000;
  let mut total = 0;
  let mut held: Vec<i32> = Vec::new();
  for &pause in pauses.iter().cycle() {
    for i in source.by_ref().take(pause) {
      // The source gets a request for each element, however many are held.
      probe.expect_request().expect_no_upstream_message().send_next(i);
      held.push(i);
    }
    if source.is_empty() {
      break;
    }
    probe.expect_no_message().request(1);
    if held.is_empty() {
      let i = source.next().expect("the source is not at its end");
      probe.expect_no_message().expect_request().expect_no_upstream_message().send_next(i);
      held.push(i);
    }
    let sum = held.drain(..).sum();
    probe.expect_next(sum);
    total += sum;
  }

  let sum = held.iter().sum();
  probe.send_complete().expect_no_message();
  probe.request(1).expect_next(sum).expect_complete();
  assert_eq!(total + sum, 500_500);
  held.len()
}

#[test]
fn pass_through_elements_unchanged_when_there_is_no_rate_difference() {
  pass_through(conflate_with_seed());
}

#[test]
fn pass_through_elements_unchanged_when_there_is_no_rate_difference_simple_conflate() {
  pass_through(conflate());
}

#[test]
fn conflate_elements_while_downstream_is_silent() {
  conflate_while_silent(conflate_with_seed());
}

#[test]
fn conflate_elements_while_downstream_is_silent_simple_conflate() {
  conflate_while_silent(conflate());
}

/// One round takes 176 elements. After five rounds and 56 elements of the sixth, 64 are left for the pause of 120.
const PAUSES: [usize; 6] = [0, 0, 3, 50, 1, 120];

/// `FlowConflateSpec.scala:110-118`. A random `Thread.sleep` in `map` varies the rate there. Here the pauses are fixed,
/// so that `Ops.scala:1079-1202` gives the sum of every element.
#[test]
fn work_on_a_variable_rate_chain() {
  assert_eq!(run_at_a_variable_rate(conflate_with_seed(), &PAUSES), 64);
}

/// `FlowConflateSpec.scala:120-128`, with the pauses of `work_on_a_variable_rate_chain`.
#[test]
fn work_on_a_variable_rate_chain_simple_conflate() {
  assert_eq!(run_at_a_variable_rate(conflate(), &PAUSES), 64);
}

#[test]
fn backpressure_subscriber_when_upstream_is_slower() {
  let mut probe = manual(conflate_with_seed());
  probe.request(1);
  probe.send_next(1);
  probe.expect_next(1);

  probe.request(1).expect_no_message();
  probe.send_next(2);
  probe.expect_next(2);

  probe.send_next(3);
  probe.send_next(4);
  probe.expect_no_message();
  probe.request(1).expect_next(7);

  probe.request(1).expect_no_message();
  probe.cancel(None);
}

#[test]
fn work_with_a_buffer_and_fold() {
  let operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> =
    vec![conflate_with_seed(), Arc::new(BufferStage::<i32>::new(50, OverflowStrategy::Backpressure))];
  let sum: i32 = LinearStreamProbe::<i32, i32>::from_elements((1..=50).collect(), operators)
    .run_to_seq()
    .expect("completes")
    .into_iter()
    .sum();
  assert_eq!(sum, (1..=50).sum::<i32>());
}

#[test]
fn restart_when_seed_throws_and_a_restarting_decider_is_used() {
  let conflate = BatchStage::try_conflate_with_seed(
    |i: i32| if i % 2 == 0 { Err(Te("I hate even seed numbers")) } else { Ok(i) },
    |sum: &mut i32, i| {
      *sum += i;
      Ok(())
    },
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let mut probe = manual(Arc::new(conflate));
  probe.expect_request();
  probe.send_next(1);
  probe.request(1).expect_next(1);
  probe.expect_request();
  probe.send_next(2);
  probe.expect_request();
  probe.send_next(3);
  probe.request(1).expect_next(3);
}

#[test]
fn restart_when_aggregate_throws_and_a_restarting_decider_is_used() {
  let conflate = BatchStage::try_conflate_with_seed(
    |s: String| Ok(s),
    |state: &mut String, elem: String| {
      if elem == "two" {
        Err(Te("two is a three letter word"))
      } else {
        state.push_str(&elem);
        Ok(())
      }
    },
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let mut probe = LinearStreamProbe::<String, String>::manual(vec![Arc::new(conflate)], &Attributes::none());
  probe.send_next("one".to_owned());
  probe.send_next("two".to_owned());
  probe.send_next("three".to_owned());
  probe.send_complete();
  probe.request_next("three".to_owned());
}

#[test]
fn resume_when_aggregate_throws_and_a_resuming_decider_is_used() {
  let conflate = BatchStage::try_conflate_with_seed(
    |i: i32| Ok(vec![i]),
    |state: &mut Vec<i32>, elem| {
      if elem == 2 {
        Err(Te("three is a four letter word"))
      } else {
        state.push(elem);
        Ok(())
      }
    },
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let mut probe = LinearStreamProbe::<i32, Vec<i32>>::manual(vec![Arc::new(conflate)], &Attributes::none());
  for i in 1..=4 {
    probe.expect_request();
    probe.send_next(i);
  }
  probe.request(1).expect_next(vec![1, 3, 4]);
}

#[test]
fn try_conflate_resumes_or_restarts_after_partial_mutation() {
  for (strategy, expected) in [(SupervisionDecider::resuming(), 6), (SupervisionDecider::restarting(), 3)] {
    let stage = BatchStage::try_conflate(|sum: &mut i32, i| {
      *sum += i;
      if i == 2 {
        Err(Te("partial update"))
      } else {
        Ok(())
      }
    })
    .with_attributes(Attributes::supervision_strategy(strategy));
    let mut probe = manual(Arc::new(stage));
    for i in 1..=3 {
      probe.send_next(i);
    }
    probe.send_complete();
    probe.request(1).expect_next(expected).expect_complete();
  }
}
