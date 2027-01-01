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

//! Port of `stream-tests/.../scaladsl/SinkForeachAsyncSpec.scala`.
//!
//! `Future { body }` runs `body` on the threads of an [`Executor`] and completes a [`TestPromise`] with its
//! result. The probe of a case is a channel.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt, iter,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc, Condvar, Mutex,
  },
  thread::{sleep, spawn},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  operators::{recover::RecoverSource, sink::SinkCompletion},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{TestPromise, TestPromiseFuture};

use super::{
  fusing_spec::source_of, stage_blueprint::await_some_within, stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// `RuntimeException` (`SinkForeachAsyncSpec.scala:248`).
#[derive(Debug)]
struct RuntimeException(&'static str);

impl fmt::Display for RuntimeException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeException {}

/// `remainingOrDefault` of the upstream `PekkoSpec`, before it is dilated.
const DEFAULT: Duration = Duration::from_secs(3);

type Body = Box<dyn FnOnce() + Send>;

/// The `ExecutionContext` of a case. Its threads end with it.
struct Executor(Sender<Body>);

impl Executor {
  /// `Executors.newFixedThreadPool(threads)`.
  fn fixed(threads: usize) -> Self {
    let (sender, bodies) = channel::<Body>();
    let bodies = Arc::new(Mutex::new(bodies));
    for _ in 0..threads {
      let bodies = bodies.clone();
      spawn(move || loop {
        let next = bodies.lock().expect("the bodies").recv();
        let Ok(body) = next else { return };
        body();
      });
    }
    Self(sender)
  }

  /// `system.dispatcher`, with more threads than a case blocks.
  fn dispatcher() -> Self {
    Self::fixed(8)
  }

  /// `Future { body }`.
  fn future(&self, body: impl FnOnce() -> Result<(), StreamError> + Send + 'static) -> TestPromiseFuture<()> {
    let promise = TestPromise::new();
    let future = promise.future();
    let run: Body = Box::new(move || match body() {
      | Ok(()) => promise.success(()),
      | Err(error) => promise.failure(error),
    });
    self.0.send(run).expect("the threads run");
    future
  }
}

/// `TestLatch(count)` and `CountDownLatch(count)`.
#[derive(Clone)]
struct Latch(Arc<(Mutex<usize>, Condvar)>);

impl Latch {
  fn new(count: usize) -> Self {
    Self(Arc::new((Mutex::new(count), Condvar::new())))
  }

  fn count_down(&self) {
    let mut count = self.0 .0.lock().expect("the count");
    *count = count.saturating_sub(1);
    self.0 .1.notify_all();
  }

  /// `Await.ready(latch, max)`, which fails when `max` has passed.
  fn ready(&self, max: Duration) -> Result<(), StreamError> {
    let count = self.0 .0.lock().expect("the count");
    let (_count, waited) = self.0 .1.wait_timeout_while(count, dilated(max), |count| *count > 0).expect("the count");
    if waited.timed_out() {
      return Err(StreamError::from_message("the latch stays closed"));
    }
    Ok(())
  }
}

/// `(1 to count).map(_ -> TestLatch(1)).toMap`.
fn latches(count: usize) -> Vec<Latch> {
  iter::repeat_with(|| Latch::new(1)).take(count).collect()
}

/// The latch of the element `n`.
fn latch_of(latches: &[Latch], n: i32) -> &Latch {
  &latches[usize::try_from(n - 1).expect("an element from 1 on")]
}

fn tell(probe: &Sender<i32>, n: i32) -> Result<(), StreamError> {
  probe.send(n).map_err(|_| StreamError::from_message("the case is over"))
}

fn expect_msg(probe: &Receiver<i32>, n: i32) {
  assert_eq!(probe.recv_timeout(dilated(DEFAULT)), Ok(n));
}

/// `probe.expectMsgAllOf(expected)`.
fn expect_msg_all_of(probe: &Receiver<i32>, expected: &[i32]) {
  let mut got: Vec<i32> =
    expected.iter().map(|_| probe.recv_timeout(dilated(DEFAULT)).expect("another message")).collect();
  got.sort_unstable();
  assert_eq!(got, expected);
}

fn expect_no_message(probe: &Receiver<i32>, max: Duration) {
  assert_eq!(probe.recv_timeout(dilated(max)), Err(RecvTimeoutError::Timeout));
}

/// `Await.result(p, max)`.
fn await_end(p: &SinkCompletion, max: Duration) -> Result<(), StreamError> {
  await_some_within(max, "the end of the stream", || p.value())
}

fn one_to(last: i32) -> Source<i32> {
  Source::from_vec((1..=last).collect())
}

/// A foreachAsync must: handle empty source (`SinkForeachAsyncSpec.scala:38-42`).
#[test]
fn handle_empty_source() {
  let (mat, executor) = (StreamSystem::start(), Executor::dispatcher());
  let sink = Sink::foreach_async(3, move |_: i32| Ok(executor.future(|| Ok(())))).expect("a parallelism");
  let p = Source::empty().run_with(&sink, &mat).expect("the stream runs");
  await_end(&p, DEFAULT).expect("the stream succeeds");
}

/// A foreachAsync must: be able to run elements in parallel (`SinkForeachAsyncSpec.scala:44-72`).
#[test]
fn be_able_to_run_elements_in_parallel() {
  let (mat, executor) = (StreamSystem::start(), Executor::fixed(4));
  let (probe_ref, probe) = channel();
  let latch = latches(4);
  let held = latch.clone();
  let sink = Sink::foreach_async(4, move |n: i32| {
    let (latch, probe) = (latch_of(&held, n).clone(), probe_ref.clone());
    Ok(executor.future(move || {
      latch.ready(DEFAULT)?;
      tell(&probe, n)
    }))
  });
  let p = one_to(4).run_with(&sink.expect("a parallelism"), &mat).expect("the stream runs");

  for n in 1..=4 {
    latch_of(&latch, n).count_down();
    expect_msg(&probe, n);
  }

  await_end(&p, Duration::from_secs(4)).expect("the stream succeeds");
  assert!(p.is_completed());
}

/// A foreachAsync must: back-pressure upstream elements when downstream is slow
/// (`SinkForeachAsyncSpec.scala:74-150`).
#[test]
fn back_pressure_upstream_elements_when_downstream_is_slow() {
  type Element = Arc<dyn Fn() -> i32 + Send + Sync>;
  const PAUSE: Duration = Duration::from_secs(2);

  let (mat, executor) = (StreamSystem::start(), Executor::fixed(1));
  let (probe_ref, probe) = channel();
  let latch = latches(4);
  let held = latch.clone();
  let sink = Sink::foreach_async(1, move |n: Element| {
    let (held, probe) = (held.clone(), probe_ref.clone());
    Ok(executor.future(move || {
      latch_of(&held, n()).ready(DEFAULT)?;
      tell(&probe, n())?;
      sleep(dilated(PAUSE));
      Ok(())
    }))
  });

  let called: Arc<[AtomicBool; 4]> = Arc::default();
  let elements = (1..=4).zip(0..).map(|(n, index): (i32, usize)| {
    let called = called.clone();
    let element: Element = Arc::new(move || {
      called[index].store(true, Ordering::SeqCst);
      n
    });
    element
  });
  let source = Source::from_vec(elements.collect());
  let p = source.run_with(&sink.expect("a parallelism"), &mat).expect("the stream runs");
  let not_called_after = |n: usize| called[n..].iter().all(|called| !called.load(Ordering::SeqCst));

  for (n, elements) in (1..=4).zip(1..) {
    latch_of(&latch, n).count_down();
    expect_msg(&probe, n);
    assert!(not_called_after(elements), "the element after {n} waits");
    if n < 4 {
      expect_no_message(&probe, PAUSE);
    }
  }

  await_end(&p, Duration::from_secs(4)).expect("the stream succeeds");
  assert!(p.is_completed());
  assert!(called.iter().all(|called| called.load(Ordering::SeqCst)));
}

/// produce elements in the order they are ready (`SinkForeachAsyncSpec.scala:153-178`).
#[test]
fn produce_elements_in_the_order_they_are_ready() {
  let (mat, executor) = (StreamSystem::start(), Executor::dispatcher());
  let (probe_ref, probe) = channel();
  let latch = latches(4);
  let held = latch.clone();
  let sink = Sink::foreach_async(4, move |n: i32| {
    let (latch, probe) = (latch_of(&held, n).clone(), probe_ref.clone());
    Ok(executor.future(move || {
      latch.ready(Duration::from_secs(5))?;
      tell(&probe, n)
    }))
  });
  let p = one_to(4).run_with(&sink.expect("a parallelism"), &mat).expect("the stream runs");

  for n in [2, 4, 3] {
    latch_of(&latch, n).count_down();
    expect_msg(&probe, n);
  }
  assert!(!p.is_completed());
  latch_of(&latch, 1).count_down();
  expect_msg(&probe, 1);

  await_end(&p, Duration::from_secs(4)).expect("the stream succeeds");
  assert!(p.is_completed());
}

/// not run more functions in parallel then specified (`SinkForeachAsyncSpec.scala:180-205`).
#[test]
fn not_run_more_functions_in_parallel_than_specified() {
  let (mat, executor) = (StreamSystem::start(), Executor::dispatcher());
  let (probe_ref, probe) = channel();
  let latch = latches(5);
  let held = latch.clone();
  let sink = Sink::foreach_async(4, move |n: i32| {
    let (latch, probe) = (latch_of(&held, n).clone(), probe_ref.clone());
    Ok(executor.future(move || {
      tell(&probe, n)?;
      latch.ready(Duration::from_secs(5))
    }))
  });
  let p = one_to(5).run_with(&sink.expect("a parallelism"), &mat).expect("the stream runs");
  expect_msg_all_of(&probe, &[1, 2, 3, 4]);
  expect_no_message(&probe, Duration::from_millis(200));
  assert!(!p.is_completed());

  latch.iter().for_each(Latch::count_down);
  expect_msg(&probe, 5);

  await_end(&p, Duration::from_secs(5)).expect("the stream succeeds");
  assert!(p.is_completed());
}

/// resume after failed future (`SinkForeachAsyncSpec.scala:207-230`).
#[test]
fn resume_after_failed_future() {
  let (mat, executor) = (StreamSystem::start(), Executor::dispatcher());
  let (probe_ref, probe) = channel();
  let latch = Latch::new(1);
  let held = latch.clone();
  let sink = Sink::foreach_async(4, move |n: i32| {
    let (latch, probe) = (held.clone(), probe_ref.clone());
    Ok(executor.future(move || {
      if n == 3 {
        return Err(StreamError::from_message("err1"));
      }
      tell(&probe, n)?;
      latch.ready(Duration::from_secs(10))
    }))
  });
  let resuming = Attributes::supervision_strategy(SupervisionDecider::resuming());
  let sink = sink.expect("a parallelism").with_attributes(resuming);
  let p = one_to(5).run_with(&sink, &mat).expect("the stream runs");

  latch.count_down();
  expect_msg_all_of(&probe, &[1, 2, 4, 5]);

  await_end(&p, Duration::from_secs(5)).expect("the stream succeeds");
}

/// finish after failed future (`SinkForeachAsyncSpec.scala:232-264`).
#[test]
fn finish_after_failed_future() {
  const LIMIT: Duration = Duration::from_secs(5);

  let (mat, executor) = (StreamSystem::start(), Executor::dispatcher());
  let (probe_ref, probe) = channel();
  let (element_4_latch, error_latch) = (Latch::new(1), Latch::new(2));
  let held = element_4_latch.clone();
  let sink = Sink::foreach_async(3, move |n: i32| {
    let (element_4_latch, error_latch, probe) = (held.clone(), error_latch.clone(), probe_ref.clone());
    Ok(executor.future(move || {
      if n == 3 {
        // The error happens only after the elements 1 and 2 have been processed.
        error_latch.ready(LIMIT)?;
        return Err(StreamError::from_error(RuntimeException("err2")));
      }
      tell(&probe, n)?;
      error_latch.count_down();
      // Holds the elements from 4 on back.
      element_4_latch.ready(LIMIT)
    }))
  });
  let stopping = Attributes::supervision_strategy(SupervisionDecider::stopping());
  let sink = sink.expect("a parallelism").with_attributes(stopping);
  let endless = source_of::<i32, _>(RecoverSource::from_iterator(|| 1..));
  let p = endless.run_with(&sink, &mat).expect("the stream runs");

  // Only the first two messages are sure to arrive before the failure.
  expect_msg_all_of(&probe, &[1, 2]);
  element_4_latch.count_down();

  let error = await_end(&p, DEFAULT).expect_err("the stream fails");
  assert_eq!(error.downcast_ref().map(|RuntimeException(message)| *message), Some("err2"), "{error:?}");
}
