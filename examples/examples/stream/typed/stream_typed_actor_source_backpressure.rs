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

//! Feeding a stream from typed actors with `ActorSource`.
//!
//! Teaches:
//! - `ActorSource::actor_ref` materializes an `ActorRef`; one message completes the stream after the
//!   buffered elements, and another one fails it at once
//! - Without backpressure the buffer decides what a slow consumer sees: a failure, or the newest elements
//! - `ActorSource::actor_ref_with_backpressure` acknowledges each element when the consumer takes it, so
//!   the feeder sends exactly as fast as the consumer asks
//! - The materialized actor stops with its stream, so a feeder that watches it learns about the end
//!
//! The actors and sources live in `fraktor_examples::stream_typed_actor_source_backpressure`, so this
//! example and its tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//! (`#actor-source-ref` 26-54, `#actor-source-with-backpressure` 59-127)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_typed_actor_source_backpressure`

use std::{
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  run_example,
  stream_collecting_subscriber::CollectingSubscriber,
  stream_support::{plain_flow, TypedActorRunner},
  stream_typed_actor_source_backpressure::{every_reading, job_feeder, newest_readings, SensorEvent},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  traversal::Keep,
};
use fraktor_stream_typed::StreamTypedBundle;

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn jobs(count: u32) -> Vec<String> {
  (1..=count).map(|number| format!("job-{number}")).collect()
}

/// Sends `events` to a stream whose consumer asks for nothing yet, and then asks for everything.
fn read_sensor(
  runner: &mut TypedActorRunner,
  streams: &StreamMaterializer,
  out: &mut dyn Write,
  source: Source<i32, ActorRef<SensorEvent>>,
  events: Vec<SensorEvent>,
) -> io::Result<()> {
  let readings = CollectingSubscriber::new();
  let sensor = source.to_mat(readings.sink(), Keep::left).run(streams).map_err(stream_error)?;
  runner.print(out, "actor-ref")?;
  events.into_iter().for_each(|event| sensor.tell(event));
  runner.print(out, "actor-ref")?;
  writeln!(out, "[actor-ref] before demand: {readings}")?;
  if readings.end().is_none() {
    readings.request(i64::MAX).map_err(stream_error)?;
    runner.print(out, "actor-ref")?;
    writeln!(out, "[actor-ref] after demand: {readings}")?;
  }
  Ok(())
}

/// `#actor-source-ref`
fn sensors(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let readings = |last| (1..=last).map(SensorEvent::Reading);
  let switched_off = || Some(SensorEvent::SwitchedOff);
  let broken = Some(SensorEvent::Broken(StreamError::from_message("the sensor broke")));

  writeln!(out, "[actor-ref] three readings fit into the buffer")?;
  read_sensor(runner, streams, out, every_reading(3), readings(3).chain(switched_off()).collect())?;
  writeln!(out, "[actor-ref] five readings overflow it")?;
  read_sensor(runner, streams, out, every_reading(3), readings(5).collect())?;
  writeln!(out, "[actor-ref] the newest of five readings are kept")?;
  read_sensor(runner, streams, out, newest_readings(3), readings(5).chain(switched_off()).collect())?;
  writeln!(out, "[actor-ref] a failure overtakes the buffered readings")?;
  read_sensor(runner, streams, out, every_reading(3), readings(3).chain(broken).collect())
}

/// `#actor-source-with-backpressure`
fn paced_feeder(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let section = "with-backpressure";
  let done = CollectingSubscriber::new();
  let feeder = job_feeder(streams.clone(), done.sink(), jobs(4), runner.output());
  drop(runner.spawn(feeder, "job-feeder")?);
  runner.print(out, section)?;
  for demand in [1, 2, 2] {
    writeln!(out, "[{section}] the consumer asks for {demand}")?;
    done.request(demand).map_err(stream_error)?;
    runner.print(out, section)?;
    writeln!(out, "[{section}] {done}")?;
  }
  Ok(())
}

/// The consumer cancels after two jobs.
fn cancelled_feeder(
  runner: &mut TypedActorRunner,
  streams: &StreamMaterializer,
  out: &mut dyn Write,
) -> io::Result<()> {
  let done = CollectingSubscriber::new();
  let first_two: Flow<String, String, _> = plain_flow(|flow| flow.take(2));
  let feeder = job_feeder(streams.clone(), first_two.to_mat(done.sink(), Keep::right), jobs(5), runner.output());
  drop(runner.spawn(feeder, "cancelled-job-feeder")?);
  runner.print(out, "cancelled")?;
  done.request(5).map_err(stream_error)?;
  runner.print(out, "cancelled")?;
  writeln!(out, "[cancelled] {done}")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut runner = TypedActorRunner::start("ActorSourceBackpressure", Arc::new(ChannelBoundary::new()))?;
  let materializer = StreamTypedBundle::system_materializer(runner.system()).map_err(io::Error::other)?;
  sensors(&mut runner, materializer.stream_materializer(), out)?;
  paced_feeder(&mut runner, materializer.stream_materializer(), out)?;
  cancelled_feeder(&mut runner, materializer.stream_materializer(), out)?;
  materializer.shutdown();
  runner.close()
}

fn main() -> io::Result<()> {
  run_example(run)
}
