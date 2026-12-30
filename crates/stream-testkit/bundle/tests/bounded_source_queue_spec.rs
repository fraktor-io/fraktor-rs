// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/BoundedSourceQueueSpec.scala` (Pekko v2.0.0).
//!
//! There is no `Source::queue` or `Source::create` yet, so [`queue`] and [`create`] build the sources from the
//! stage as `Source.scala:935-936,969-979` does.
//!
//! Each test starts a system of its own and checks that no stage is left over, as `StreamSpec.scala:46-73` does. A test
//! whose stream does not end shuts the materializer down first, as `stopAllChildren` stops the streams.

extern crate fraktor_actor;

use std::{
  collections::hash_map::RandomState,
  error::Error,
  fmt,
  hash::{BuildHasher, Hasher},
  panic::catch_unwind,
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc, Barrier,
  },
  thread::{available_parallelism, sleep, Builder},
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::queue::{BoundedQueueStage, BoundedSourceQueue, QueueError, QueueOfferResult},
  operators::{windowing::GroupedWeightedStage, AccumulateStage, MapStage},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink, TestSubscriber};

use super::{
  from_materialization_spec::{await_some, head},
  fusing_spec::source_of,
  interpreter_spec::typed,
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// `new RuntimeException("oops")`.
#[derive(Debug)]
struct Oops;

impl fmt::Display for Oops {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("oops")
  }
}

impl Error for Oops {}

/// `Source.queue[T](bufferSize)`.
fn queue<T: Send + 'static>(buffer_size: usize) -> Source<T, BoundedSourceQueue<T>> {
  source_of(BoundedQueueStage::new(buffer_size))
}

/// `Source.create[T](bufferSize)(producer)`.
fn create<T: Send + 'static>(
  buffer_size: usize,
  producer: impl Fn(&BoundedSourceQueue<T>) + Send + Sync + 'static,
) -> Source<T> {
  queue(buffer_size).map_materialized_value(move |queue: BoundedSourceQueue<T>| {
    if let Err(error) = StreamError::catching(|| producer(&queue)) {
      queue.fail(error).expect("a running queue");
    }
    NotUsed
  })
}

/// `source.toMat(Sink.fromSubscriber(TestSubscriber.probe))(Keep.left).run()`, with its system and its probe.
fn run_probed(
  source: Source<i32, BoundedSourceQueue<i32>>,
) -> (StreamSystem, BoundedSourceQueue<i32>, Arc<TestSubscriber<i32>>) {
  let mat = StreamSystem::start();
  let sub = TestSubscriber::probe();
  let queue = source.to_mat(Sink::from_subscriber(sub.clone()), Keep::left).run(&mat).expect("the stream runs");
  (mat, queue, sub)
}

/// `GroupedWeighted(size, ConstantFun.oneLong)`.
fn grouped(size: i64) -> Flow<i32, Vec<i32>, NotUsed> {
  typed(GroupedWeightedStage::try_new(size, |_: &i32| 1).expect("a positive size"))
}

/// No stage is left over after the end of the stream.
fn assert_stopped(mat: &StreamSystem) {
  StreamTestKit::assert_all_stages_stopped(mat, || ());
}

/// Stops a stream that does not end by itself. No stage is left over.
fn assert_stopped_by_shutdown(mat: &StreamSystem) {
  StreamTestKit::assert_all_stages_stopped(mat, || mat.shutdown());
}

fn assert_enqueued(result: &QueueOfferResult) {
  assert!(matches!(result, QueueOfferResult::Enqueued), "expected Enqueued, got {result:?}");
}

fn is_failure(result: &QueueOfferResult, ex: &StreamError) -> bool {
  matches!(result, QueueOfferResult::Failure(error) if error.same_instance(ex))
}

/// `assertThrows[IllegalStateException]`: a second end of the queue is refused.
fn assert_already_completed(result: Result<(), StreamError>) {
  let error = result.expect_err("the queue has ended");
  assert!(matches!(error.downcast_ref(), Some(QueueError::AlreadyCompleted)), "unexpected error: {error}");
}

/// BoundedSourceQueue should: not drop elements if buffer is not full (`BoundedSourceQueueSpec.scala:39-58`).
#[test]
fn not_drop_elements_if_buffer_is_not_full() {
  let (mat, queue, sub) = run_probed(queue(100));
  for i in 1..=100 {
    assert_enqueued(&queue.offer(i));
  }
  queue.complete().expect("a running queue");
  assert!(queue.is_completed());
  for i in 1..=100 {
    sub.request(1).expect_next(i);
  }
  sub.expect_complete();
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: drop elements if buffer is full (`BoundedSourceQueueSpec.scala:60-77`).
#[test]
fn drop_elements_if_buffer_is_full() {
  let (mat, queue, _sub) = run_probed(queue(10));
  let dropped = (1..=100).filter(|i| matches!(queue.offer(*i), QueueOfferResult::Dropped)).count();
  // it should be 100 elements - 10 buffer slots = 90, but there might be other implicit buffers involved
  assert!(dropped > 80, "only {dropped} elements were dropped");
  assert_stopped_by_shutdown(&mat);
}

/// BoundedSourceQueue should: buffer size cannot be less than 1 (`BoundedSourceQueueSpec.scala:79-81`).
#[test]
fn buffer_size_cannot_be_less_than_1() {
  let payload = catch_unwind(|| drop(queue::<i32>(0))).expect_err("a buffer of 0 is refused");
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"bufferSize must be greater than 0"));
}

/// BoundedSourceQueue should: raise exception if the queue is completed twice
/// (`BoundedSourceQueueSpec.scala:83-90`).
#[test]
fn raise_exception_if_the_queue_is_completed_twice() {
  let (mat, queue, _sub) = run_probed(queue(1));
  queue.complete().expect("a running queue");
  assert!(queue.is_completed());
  assert_already_completed(queue.complete());
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: raise exception if the queue is failed twice (`BoundedSourceQueueSpec.scala:92-99`).
#[test]
fn raise_exception_if_the_queue_is_failed_twice() {
  let (mat, queue, _sub) = run_probed(queue(1));
  let ex = StreamError::from_error(Oops);
  queue.fail(ex.clone()).expect("a running queue");
  assert!(queue.is_completed());
  assert_already_completed(queue.fail(ex));
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: return a QueueClosed result if completed (`BoundedSourceQueueSpec.scala:101-110`).
#[test]
fn return_a_queue_closed_result_if_completed() {
  let (mat, queue, sub) = run_probed(queue(10));
  queue.complete().expect("a running queue");
  assert!(queue.is_completed());
  let result = queue.offer(1);
  assert!(matches!(result, QueueOfferResult::QueueClosed), "unexpected result: {result:?}");
  sub.expect_subscription().request(1).expect("request");
  sub.expect_complete();
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: return a Failure result if queue failed (`BoundedSourceQueueSpec.scala:112-122`).
#[test]
fn return_a_failure_result_if_queue_failed() {
  let (mat, queue, sub) = run_probed(queue(10));
  let ex = StreamError::from_error(Oops);
  queue.fail(ex.clone()).expect("a running queue");
  assert!(queue.is_completed());
  let result = queue.offer(1);
  assert!(is_failure(&result, &ex), "unexpected result: {result:?}");
  let error = sub.request(1).expect_error();
  assert!(error.same_instance(&ex), "unexpected error: {error}");
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: return a Failure result if stream failed (`BoundedSourceQueueSpec.scala:124-133`).
#[test]
fn return_a_failure_result_if_stream_failed() {
  let ex = StreamError::from_error(Oops);
  let thrown = ex.clone();
  let failing = typed::<i32, i32>(MapStage::try_new(move |_: i32| Err::<i32, _>(thrown.clone())));
  let (mat, queue, sub) = run_probed(queue(10).via(failing));
  assert_enqueued(&queue.offer(1));
  sub.expect_subscription().request(1).expect("request");
  let error = sub.expect_error();
  assert!(error.same_instance(&ex), "unexpected error: {error}");
  // internal state will be eventually updated when stream cancellation reaches BoundedSourceQueueStage
  await_some(|| is_failure(&queue.offer(1), &ex).then_some(()));
  assert_stopped(&mat);
}

/// `ThreadLocalRandom.current().nextInt(0, Int.MaxValue)`, as a xorshift generator.
struct ThreadRandom(u64);

impl ThreadRandom {
  fn new() -> Self {
    Self(RandomState::new().build_hasher().finish() | 1)
  }

  fn next_int(&mut self) -> i64 {
    self.0 ^= self.0 << 13;
    self.0 ^= self.0 >> 7;
    self.0 ^= self.0 << 17;
    (self.0 >> 32) as i64 % i64::from(i32::MAX)
  }
}

/// One `QueueingThread` (`BoundedSourceQueueSpec.scala:147-180`).
fn offer_at_random(queue: &BoundedSourceQueue<i64>, counter: &AtomicI64) {
  const STOP_PROB: i64 = 10_000; // specifies run time of test indirectly
  let mut random = ThreadRandom::new();
  loop {
    let i = random.next_int();
    match queue.offer(i) {
      | QueueOfferResult::Enqueued => {
        counter.fetch_add(i, Ordering::SeqCst);
      },
      | QueueOfferResult::Dropped => {},
      | unexpected => panic!("Saw {unexpected:?} should not happen in this test"),
    }
    if i % STOP_PROB == 0 {
      return; // probabilistic exit condition
    }
    if i % 100 == 0 {
      sleep(dilated(Duration::from_millis(1))); // probabilistic producer throttling delay
    }
  }
}

/// BoundedSourceQueue should: only flag elements as enqueued that will also be passed to downstream in the absence of
/// cancellation or completion (`BoundedSourceQueueSpec.scala:135-195`).
#[test]
fn only_flag_elements_as_enqueued_that_will_also_be_passed_to_downstream() {
  let mat = StreamSystem::start();
  let sum = Flow::from_function(|element: i64| element)
    .via_stage(AccumulateStage::fold(0_i64, |sum: &mut i64, element: i64| *sum += element))
    .to_mat(head(), Keep::right);
  let (queue, result) = queue::<i64>(100_000).to_mat(sum, Keep::both).run(&mat).expect("the stream runs");

  let counter = Arc::new(AtomicI64::new(0));
  let num_threads = available_parallelism().expect("the number of processors").get() * 4;
  let start_barrier = Arc::new(Barrier::new(num_threads));
  let threads: Vec<_> = (1..=num_threads)
    .map(|i| {
      let (queue, counter, start_barrier) = (queue.clone(), counter.clone(), start_barrier.clone());
      let body = move || {
        start_barrier.wait(); // wait for all threads being in this state before starting race
        offer_at_random(&queue, &counter);
      };
      Builder::new().name(format!("QueuingThread-{i}")).spawn(body).expect("a thread")
    })
    .collect();
  for thread in threads {
    thread.join().expect("every offer is enqueued or dropped");
  }
  queue.complete().expect("a running queue");
  assert!(queue.is_completed());

  let deadline = Instant::now() + dilated(Duration::from_secs(15));
  while !result.is_completed() && Instant::now() < deadline {
    sleep(dilated(Duration::from_millis(1)));
  }
  let total = result.value().expect("the sum in time").expect("the stream completes");
  assert_eq!(total, counter.load(Ordering::SeqCst));
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: deliver bursts of messages (`BoundedSourceQueueSpec.scala:198-216`).
///
/// This test verifies that the wakeup signal is triggered correctly.
#[test]
fn deliver_bursts_of_messages() {
  const BURST_SIZE: i32 = 100;
  let mat = StreamSystem::start();
  let source = queue(128).via(grouped(BURST_SIZE as i64)).async_boundary();
  let (send_queue, downstream) = source.to_mat(TestSink::probe(), Keep::both).run(&mat).expect("the stream runs");
  downstream.request(10);

  for round in 1..=100_000_i32 {
    let burst: Vec<i32> = (1..=BURST_SIZE).map(|n| round * 1000 + n).collect();
    for message in &burst {
      let result = send_queue.offer(*message);
      assert!(matches!(result, QueueOfferResult::Enqueued), "offer failed at message {message}: {result:?}");
    }
    downstream.expect_next_with_timeout_pf(Duration::from_secs(30), |group: &Vec<i32>| (*group == burst).then_some(()));
    downstream.request(1);
  }

  downstream.cancel();
  assert_stopped(&mat);
}

/// BoundedSourceQueue should: provide info about number of messages (`BoundedSourceQueueSpec.scala:218-229`).
#[test]
fn provide_info_about_number_of_messages() {
  let (mat, queue, _sub) = run_probed(queue(100));
  queue.offer(1);
  assert_eq!(queue.size(), 1);
  for i in 2..=100 {
    queue.offer(i);
  }
  assert_eq!(queue.size(), 100);
  assert_stopped_by_shutdown(&mat);
}

/// BoundedSourceQueue should: can be used to create create method (`BoundedSourceQueueSpec.scala:231-243`).
#[test]
fn can_be_used_to_create_create_method() {
  let source = create(1024, |queue: &BoundedSourceQueue<&'static str>| {
    queue.offer("a");
    queue.offer("b");
    queue.complete().expect("a running queue");
  });
  let mat = StreamSystem::start();
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.expect_subscription();
  probe.request(2).expect_next("a").expect_next("b").expect_complete();
  assert_stopped(&mat);
}
