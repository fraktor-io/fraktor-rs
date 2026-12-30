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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sources that an actor feeds, with and without backpressure.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//!   (`#actor-source-ref` 26-54, `#actor-source-with-backpressure` 59-127)
//! - `stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala`
//!   (`actorRef` 59-70, `actorRefWithBackpressure` 96-107; the actor stops when the stream ends, 51-52 and 86-87)

mod feeder_command;
mod job_event;
mod sensor_event;

use std::collections::VecDeque;

pub use feeder_command::FeederCommand;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  graph_ops::GraphFragment,
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  traversal::NotUsed,
};
use fraktor_stream_typed_kernel::actor_source::ActorSource;
pub use job_event::JobEvent;
pub use sensor_event::SensorEvent;

use crate::stream_support::{plain_flow, StageSource};

fn sensor_source_with(buffer_size: u32, overflow: OverflowStrategy) -> Source<i32, ActorRef<SensorEvent>> {
  let events = ActorSource::actor_ref(
    |event| matches!(event, SensorEvent::SwitchedOff),
    |event| match event {
      | SensorEvent::Broken(error) => Some(error.clone()),
      | _ => None,
    },
    buffer_size,
    overflow,
  );
  Source::from_graph(GraphFragment::from_stage(StageSource::new(events))).via(plain_flow(|flow| {
    flow.collect(|event| match event {
      | SensorEvent::Reading(value) => Some(value),
      | _ => None,
    })
  }))
}

/// Emits every reading sent to the materialized actor, and fails when more than `buffer_size` readings wait
/// for demand.
#[must_use]
pub fn every_reading(buffer_size: u32) -> Source<i32, ActorRef<SensorEvent>> {
  sensor_source_with(buffer_size, OverflowStrategy::Fail)
}

/// Emits the readings sent to the materialized actor, and keeps only the `buffer_size` newest ones that wait
/// for demand.
#[must_use]
pub fn newest_readings(buffer_size: u32) -> Source<i32, ActorRef<SensorEvent>> {
  sensor_source_with(buffer_size, OverflowStrategy::DropHead)
}

/// Emits the jobs sent to the materialized actor, and tells `feeder` [`FeederCommand::JobTaken`] for each one.
///
/// The stream fails when a job arrives before the previous one was taken.
#[must_use]
pub fn job_source(feeder: ActorRef<FeederCommand>) -> Source<String, ActorRef<JobEvent>> {
  let events = ActorSource::actor_ref_with_backpressure(
    feeder,
    FeederCommand::JobTaken,
    |event| match event {
      | JobEvent::NoMoreJobs => Some(CompletionStrategy::Draining),
      | JobEvent::ClosedNow => Some(CompletionStrategy::Immediately),
      | _ => None,
    },
    |event| match event {
      | JobEvent::Lost(error) => Some(error.clone()),
      | _ => None,
    },
  );
  Source::from_graph(GraphFragment::from_stage(StageSource::new(events))).via(plain_flow(|flow| {
    flow.collect(|event| match event {
      | JobEvent::Job(name) => Some(name),
      | _ => None,
    })
  }))
}

/// Runs a stream into `workers` and feeds it `jobs`, one for each [`FeederCommand::JobTaken`].
///
/// The feeder watches the actor of its stream, so it also stops when `workers` cancel the stream, and
/// reports how many jobs it could not send.
#[must_use]
pub fn job_feeder(
  materializer: StreamMaterializer,
  workers: Sink<String, NotUsed>,
  jobs: Vec<String>,
  output: ActorRef<String>,
) -> Behavior<FeederCommand> {
  Behaviors::setup(move |ctx| {
    let stream = match job_source(ctx.self_ref()).to(workers.clone()).run(&materializer) {
      | Ok(stream) => stream,
      | Err(error) => {
        output.tell(format!("the stream did not start: {error}"));
        return Behaviors::stopped();
      },
    };
    ctx.watch_with(&stream, FeederCommand::StreamEnded);
    let mut left = VecDeque::from(jobs.clone());
    send_next(&stream, &mut left, &output);
    feeding(stream, left, output.clone())
  })
}

fn feeding(stream: ActorRef<JobEvent>, left: VecDeque<String>, output: ActorRef<String>) -> Behavior<FeederCommand> {
  Behaviors::receive_mut_message(left, move |left, command| match command {
    | FeederCommand::JobTaken => {
      send_next(&stream, left, &output);
      Behaviors::same()
    },
    | FeederCommand::StreamEnded => {
      output.tell(format!("feeder stops with {} unsent jobs", left.len()));
      Behaviors::stopped()
    },
  })
}

fn send_next(stream: &ActorRef<JobEvent>, left: &mut VecDeque<String>, output: &ActorRef<String>) {
  match left.pop_front() {
    | Some(job) => {
      output.tell(format!("feeder sends {job}"));
      stream.tell(JobEvent::Job(job));
    },
    | None => {
      output.tell("feeder has no more jobs".to_owned());
      stream.tell(JobEvent::NoMoreJobs);
    },
  }
}
