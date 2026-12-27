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

//! `Source`, `Flow`, `Sink` and `RunnableGraph` need a stream supervisor, whose actors run them.

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SyncProcessingLimitAttribute},
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::{MaterializerError, StreamError},
  materializer::StreamMaterializer,
};
use support::{TestSystem, TestTime};

const ELEMENTS: i32 = 200;

/// Requests everything and keeps what arrives until the stream completes.
#[derive(Default)]
struct Seen {
  items: Mutex<Vec<i32>>,
  completed: Mutex<bool>,
}

impl Subscriber<i32> for Seen {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.items.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    panic!("the stream failed: {error}");
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    *self.completed.lock().unwrap() = true;
    Ok(())
  }
}

/// Every actor-backed materializer has a supervisor (`PhasedFusingActorMaterializer.scala:112-135`). Without
/// one, `run` returns an error: it neither panics nor runs the stream on the calling thread.
#[test]
fn a_materializer_without_a_supervisor_runs_nothing() {
  let materializer = StreamMaterializer::defaults();
  let handled = Arc::new(Mutex::new(0));
  let count = handled.clone();
  let source = Source::from_vec(vec![1, 2, 3]).via(Flow::from_function(move |element: i32| {
    *count.lock().unwrap() += 1;
    element
  }));
  let seen = Arc::new(Seen::default());
  let sink = Sink::from_subscriber(seen.clone());

  let publisher = source.run_with(&Sink::as_publisher(false), &materializer).map(drop);
  for refused in [
    source.run_with(&sink, &materializer).map(drop),
    source.clone().to(sink).run(&materializer).map(drop),
    source.async_boundary().run_with(&Sink::from_subscriber(seen.clone()), &materializer).map(drop),
    publisher,
  ] {
    let error = refused.expect_err("no actor can run the stream");
    assert_eq!(error.downcast_ref(), Some(&MaterializerError::NoSupervisor));
  }
  assert_eq!(*handled.lock().unwrap(), 0);
  assert!(seen.items.lock().unwrap().is_empty());
}

/// The mailbox runs that a fused stream takes with `limit`.
fn mailbox_runs(limit: u32) -> usize {
  let (mut system, supervisor) = TestSystem::start("DslSyncProcessingLimit");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let seen = Arc::new(Seen::default());
  system.run_until_idle();
  Source::from_vec((0..ELEMENTS).collect())
    .via(Flow::from_function(|element| element + 1))
    .to(Sink::from_subscriber(seen.clone()))
    .add_attributes(Attributes::from_attribute(SyncProcessingLimitAttribute::new(limit)))
    .run(&materializer)
    .expect("the stream runs");
  // The supervisor starts the island on a thread of the internal dispatcher.
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
  let mut runs = 0;
  while !*seen.completed.lock().unwrap() {
    if system.run_one() {
      runs += 1;
    } else {
      assert!(Instant::now() < deadline, "the stream did not complete after {runs} runs");
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }
  assert!(seen.items.lock().unwrap().iter().copied().eq(1..=ELEMENTS));
  runs
}

/// `ActorAttributes.syncProcessingLimit`: an island gives its thread back after that many events
/// (`ActorGraphInterpreter.scala:970-971,1048`, `Attributes.scala:978-984`).
#[test]
fn the_sync_processing_limit_of_a_graph_bounds_a_run_of_its_actor() {
  let (tight, loose): (usize, usize) = (mailbox_runs(1), mailbox_runs(100_000));
  assert!(tight > 10 * loose, "limit 1 took {tight} mailbox runs, limit 100000 took {loose}");
}
