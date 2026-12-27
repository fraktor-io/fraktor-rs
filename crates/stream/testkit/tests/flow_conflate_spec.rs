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
  operators::{BatchStage, BufferStage, FlowStage, MapStage, OverflowStrategy},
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

fn variable_rate_sum(operator: Arc<dyn FlowStage<Mat = NotUsed>>) -> i32 {
  let operators = vec![operator, Arc::new(MapStage::new(|i: i32| i)) as Arc<dyn FlowStage<Mat = NotUsed>>];
  LinearStreamProbe::<i32, i32>::from_elements((1..=1000).collect(), operators)
    .run_to_seq()
    .expect("completes")
    .into_iter()
    .sum()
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

#[test]
fn work_on_a_variable_rate_chain() {
  assert_eq!(variable_rate_sum(conflate_with_seed()), 500_500);
}

#[test]
fn work_on_a_variable_rate_chain_simple_conflate() {
  assert_eq!(variable_rate_sum(conflate()), 500_500);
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
