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
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the sources and the feeder of the `stream_typed_actor_source_backpressure` example.

use std::sync::Arc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_support::plain_flow,
  stream_typed_actor_source_backpressure::{
    every_reading, job_feeder, job_source, newest_readings, FeederCommand, JobEvent, SensorEvent,
  },
};
use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::{BufferOverflowError, StreamError},
  materializer::StreamMaterializer,
  traversal::Keep,
};

use crate::typed_stream_kit::{drain, failure_of, settle, texts, with_streams, LIMIT};

fn run<T: Send + 'static, M: Send + 'static>(
  source: Source<T, ActorRef<M>>,
  streams: &StreamMaterializer,
) -> (ActorRef<M>, Arc<CollectingSubscriber<T>>) {
  let subscriber = CollectingSubscriber::new();
  let actor = source.to_mat(subscriber.sink(), Keep::left).run(streams).expect("the stream runs");
  (actor, subscriber)
}

#[test]
fn a_completion_message_ends_the_stream_after_the_buffered_readings() {
  with_streams("SensorCompletes", |_, materializer| {
    let (sensor, readings) = run(every_reading(4), materializer.stream_materializer());
    settle(materializer);
    (1..=4).for_each(|value| sensor.tell(SensorEvent::Reading(value)));
    sensor.tell(SensorEvent::SwitchedOff);
    settle(materializer);
    assert!(readings.end().is_none(), "the buffered readings come first");

    drain(materializer, &readings);

    assert_eq!(readings.items(), [1, 2, 3, 4]);
    assert!(matches!(readings.end(), Some(Ok(()))));
  });
}

#[test]
fn a_failure_message_ends_the_stream_before_the_buffered_readings() {
  with_streams("SensorFails", |_, materializer| {
    let (sensor, readings) = run(every_reading(4), materializer.stream_materializer());
    settle(materializer);
    sensor.tell(SensorEvent::Reading(1));
    sensor.tell(SensorEvent::Broken(StreamError::from_message("the sensor broke")));
    settle(materializer);

    assert_eq!(failure_of(&readings).to_string(), "the sensor broke");
    assert!(readings.items().is_empty());
  });
}

#[test]
fn a_full_buffer_fails_the_stream_or_drops_the_oldest_readings() {
  with_streams("SensorOverflow", |_, materializer| {
    let (every, all) = run(every_reading(2), materializer.stream_materializer());
    let (newest, kept) = run(newest_readings(2), materializer.stream_materializer());
    settle(materializer);
    for value in 1..=5 {
      every.tell(SensorEvent::Reading(value));
      newest.tell(SensorEvent::Reading(value));
    }
    settle(materializer);

    let error = failure_of(&all);
    assert!(error.downcast_ref::<BufferOverflowError>().is_some(), "{error:?}");
    drain(materializer, &kept);
    assert_eq!(kept.items(), [4, 5]);
  });
}

#[test]
fn the_feeder_is_at_most_one_job_ahead_of_the_consumer() {
  with_streams("FeederPace", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let done = CollectingSubscriber::new();
    let jobs = texts(&["a", "b", "c", "d"]);
    let feeder =
      job_feeder(materializer.stream_materializer().clone(), done.sink(), jobs.clone(), output.actor_ref().clone());
    let feeder = kit.spawn(feeder);

    for (taken, job) in jobs.iter().enumerate() {
      settle(materializer);
      assert_eq!(output.receive_message_within(LIMIT), format!("feeder sends {job}"));
      output.expect_no_message();
      assert_eq!(done.items(), jobs[..taken]);
      done.request(1).expect("the stream takes the demand");
    }

    let end = texts(&["feeder has no more jobs", "feeder stops with 0 unsent jobs"]);
    assert_eq!(output.receive_messages_within(2, LIMIT), end);
    output.expect_terminated_within(&feeder, LIMIT);
    assert_eq!(done.items(), jobs);
    assert!(matches!(done.end(), Some(Ok(()))));
  });
}

#[test]
fn the_feeder_stops_when_the_consumer_cancels() {
  with_streams("FeederCancelled", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let done = CollectingSubscriber::new();
    let first = plain_flow(|flow| flow.take(1)).to_mat(done.sink(), Keep::right);
    let streams = materializer.stream_materializer().clone();
    let feeder = kit.spawn(job_feeder(streams, first, texts(&["a", "b", "c"]), output.actor_ref().clone()));

    drain(materializer, &done);

    let lines = texts(&["feeder sends a", "feeder sends b", "feeder stops with 1 unsent jobs"]);
    assert_eq!(output.receive_messages_within(3, LIMIT), lines);
    output.expect_terminated_within(&feeder, LIMIT);
    assert_eq!(done.items(), texts(&["a"]));
  });
}

#[test]
fn the_completion_strategy_decides_about_the_waiting_job() {
  with_streams("JobCompletion", |kit, materializer| {
    let acks = kit.create_test_probe::<FeederCommand>();
    for (end, expected) in [(JobEvent::NoMoreJobs, texts(&["a"])), (JobEvent::ClosedNow, Vec::new())] {
      let (stream, done) = run(job_source(acks.actor_ref().clone()), materializer.stream_materializer());
      settle(materializer);
      stream.tell(JobEvent::Job("a".to_owned()));
      stream.tell(end);
      settle(materializer);
      if done.end().is_none() {
        drain(materializer, &done);
      }

      assert_eq!(done.items(), expected);
      assert!(matches!(done.end(), Some(Ok(()))));
    }
  });
}

#[test]
fn a_job_before_the_acknowledgement_fails_the_stream() {
  with_streams("JobTooEarly", |kit, materializer| {
    let acks = kit.create_test_probe::<FeederCommand>();
    let (stream, done) = run(job_source(acks.actor_ref().clone()), materializer.stream_materializer());
    settle(materializer);
    stream.tell(JobEvent::Job("a".to_owned()));
    stream.tell(JobEvent::Job("too early".to_owned()));
    settle(materializer);

    let error = failure_of(&done).to_string();
    assert!(error.contains("Received new element before ack was signaled back"), "{error}");
    acks.expect_no_message();
  });
}

#[test]
fn a_lost_feeder_fails_the_stream_with_its_error() {
  with_streams("JobLost", |kit, materializer| {
    let acks = kit.create_test_probe::<FeederCommand>();
    let (stream, done) = run(job_source(acks.actor_ref().clone()), materializer.stream_materializer());
    drain(materializer, &done);
    stream.tell(JobEvent::Job("a".to_owned()));
    assert_eq!(acks.receive_message_within(LIMIT), FeederCommand::JobTaken);
    stream.tell(JobEvent::Lost(StreamError::from_message("the feeder is lost")));
    settle(materializer);

    assert_eq!(done.items(), texts(&["a"]));
    assert_eq!(failure_of(&done).to_string(), "the feeder is lost");
  });
}
