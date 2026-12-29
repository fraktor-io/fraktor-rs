// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/AggregateWithBoundarySpec.scala`.
//!
//! The four cases of `AggregateWithTimeBoundaryAndSimulatedTimeSpec` (`:239-400`) are open:
//! `AggregateWithBoundaryStage` has no `emitOnTimer` (`AggregateWithBoundary.scala:34,51-78`).
//! A function that throws in the original returns an `Err` here.

extern crate fraktor_actor;

use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Source, error::StreamError, operators::lazy_future_unfold::AggregateWithBoundaryStage,
  supervision::SupervisionDecider,
};

use super::{stage_blueprint::await_seq, stream_system::StreamSystem};

type Buffer = Vec<i32>;
type Stage = AggregateWithBoundaryStage<i32, Buffer, Buffer>;

fn boom<T>() -> Result<T, StreamError> {
  Err(StreamError::from_message("boom"))
}

/// `(buffer, i) => { buffer += i; (buffer, isFull(buffer)) }`.
fn append_until(is_full: impl Fn(&Buffer) -> bool) -> impl Fn(Buffer, i32) -> Result<(Buffer, bool), StreamError> {
  move |mut buffer, i| {
    buffer.push(i);
    let full = is_full(&buffer);
    Ok((buffer, full))
  }
}

/// `Await.result(Source(1 to last).via(stage).withAttributes(attributes).runWith(Sink.collection), 30.seconds)`.
fn collect(last: i32, stage: Stage, attributes: Attributes) -> Vec<Buffer> {
  let source = Source::from_vec((1..=last).collect()).via_stage(stage).with_attributes(attributes);
  await_seq(&source, &StreamSystem::start())
}

fn supervised(decider: SupervisionDecider) -> Attributes {
  Attributes::supervision_strategy(decider)
}

/// The stage of the two cases whose `aggregate` fails at the element 3.
fn failing_at_3() -> Stage {
  let append = append_until(|buffer| buffer.len() >= 3);
  AggregateWithBoundaryStage::new(
    || Ok(Buffer::new()),
    move |buffer, i| if i == 3 { boom() } else { append(buffer, i) },
    Ok,
  )
}

/// The stage of the two cases whose `harvest` fails for a buffer that has the element 3.
fn failing_to_harvest_3() -> Stage {
  AggregateWithBoundaryStage::new(
    || Ok(Buffer::new()),
    append_until(|buffer| buffer.len() >= 2),
    |buffer| {
      if buffer.contains(&3) {
        boom()
      } else {
        Ok(buffer)
      }
    },
  )
}

/// `AggregateWithBoundarySpec.scala:35-48`.
#[test]
fn split_aggregator_by_size() {
  let stage = AggregateWithBoundaryStage::new(|| Ok(Buffer::new()), append_until(|buffer| buffer.len() >= 3), Ok);
  assert_eq!(collect(7, stage, Attributes::none()), [vec![1, 2, 3], vec![4, 5, 6], vec![7]]);
}

/// `AggregateWithBoundarySpec.scala:50-65`.
#[test]
fn split_aggregator_by_size_and_harvest() {
  let harvest = |mut buffer: Buffer| {
    buffer.push(-1);
    Ok(buffer)
  };
  let stage = AggregateWithBoundaryStage::new(|| Ok(Buffer::new()), append_until(|buffer| buffer.len() >= 3), harvest);
  assert_eq!(collect(7, stage, Attributes::none()), [vec![1, 2, 3, -1], vec![4, 5, 6, -1], vec![7, -1]]);
}

/// `AggregateWithBoundarySpec.scala:67-79`.
#[test]
fn split_aggregator_by_custom_weight_condition() {
  let stage =
    AggregateWithBoundaryStage::new(|| Ok(Buffer::new()), append_until(|buffer| buffer.iter().sum::<i32>() >= 10), Ok);
  assert_eq!(collect(7, stage, Attributes::none()), [vec![1, 2, 3, 4], vec![5, 6], vec![7]]);
}

/// `AggregateWithBoundarySpec.scala:81-95`.
#[test]
fn resume_and_reset_aggregate_state_when_aggregate_throws() {
  assert_eq!(collect(4, failing_at_3(), supervised(SupervisionDecider::resuming())), [[4]]);
}

/// `AggregateWithBoundarySpec.scala:97-111`.
#[test]
fn restart_and_reset_aggregate_state_when_aggregate_throws() {
  assert_eq!(collect(4, failing_at_3(), supervised(SupervisionDecider::restarting())), [[4]]);
}

/// `AggregateWithBoundarySpec.scala:113-131`.
#[test]
fn resume_when_allocate_throws_and_drop_failing_element() {
  let allocations = AtomicUsize::new(0);
  let allocate = move || if allocations.fetch_add(1, Ordering::Relaxed) == 0 { boom() } else { Ok(Buffer::new()) };
  let stage = AggregateWithBoundaryStage::new(allocate, append_until(|buffer| buffer.len() >= 2), Ok);
  assert_eq!(collect(5, stage, supervised(SupervisionDecider::resuming())), [[2, 3], [4, 5]]);
}

/// `AggregateWithBoundarySpec.scala:133-149`.
#[test]
fn resume_when_harvest_throws_and_drop_failing_aggregate() {
  assert_eq!(collect(5, failing_to_harvest_3(), supervised(SupervisionDecider::resuming())), [vec![1, 2], vec![5]]);
}

/// `AggregateWithBoundarySpec.scala:151-167`.
#[test]
fn resume_when_harvest_throws_on_upstream_finish_and_complete() {
  assert_eq!(collect(3, failing_to_harvest_3(), supervised(SupervisionDecider::resuming())), [[1, 2]]);
}
