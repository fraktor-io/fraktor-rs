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

//! `ScriptedTest.runScript` on the actor system
//! (`stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala:140-261`).
//!
//! `ScriptRunner` of the testkit drives the operators without actors. [`run_script`] materializes them between
//! a `TestPublisher` and a `TestSubscriber` as `ChainSetup` does (`ChainSetup.scala:50-56`), so the elements
//! pass the input boundary and the output boundary of the actor.

use std::{
  collections::hash_map::RandomState,
  fmt::Debug,
  hash::BuildHasher,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Subscription,
  dsl::{Flow, Sink, Source},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, Script, SubscriberEvent, TestPublisher, TestSubscriber};

use super::stream_system::StreamSystem;

/// The default `maximumOverrun`, `maximumRequest` and `maximumBuffer` of `runScript`.
const DEFAULT_MAXIMUM: usize = 3;
/// `doRun` fails after this many rounds without any signal.
const MAX_IDLE_ROUNDS: usize = 250;
/// The wait of `shakeIt` for the signals of each probe.
const SHAKE_WAIT: Duration = Duration::from_millis(1);

/// `ThreadLocalRandom.current`: every `RandomState` has its own keys.
pub(crate) fn random_bits() -> u64 {
  RandomState::new().hash_one(0_u8)
}

/// `ThreadLocalRandom.current.nextInt(low, high)`.
fn next_int(low: usize, high: usize) -> usize {
  low + (random_bits() % (high - low) as u64) as usize
}

/// `ScriptedTest.ScriptRunner`, with the probes of `ChainSetup`.
struct ActorScriptRunner<In, Out> {
  upstream: Arc<TestPublisher<In>>,
  downstream: Arc<TestSubscriber<Out>>,
  downstream_subscription: Arc<dyn Subscription>,
  script: Script<In, Out>,
  remaining_demand: usize,
  pending_requests: i64,
  outstanding_demand: usize,
  completed: bool,
  debug_log: Vec<String>,
}

/// Runs `script` against the operators that `op` appends, on the actors of `system` (`runScript`).
pub(crate) fn run_script<In, Out>(
  system: &StreamSystem,
  script: Script<In, Out>,
  op: impl FnOnce(Flow<In, In, NotUsed>) -> Flow<In, Out, NotUsed>,
) where
  In: Clone + Debug + Send + Sync + 'static,
  Out: Clone + PartialEq + Debug + Send + Sync + 'static,
{
  ActorScriptRunner::new(system, script, op).run();
}

impl<In, Out> ActorScriptRunner<In, Out>
where
  In: Clone + Debug + Send + Sync + 'static,
  Out: Clone + PartialEq + Debug + Send + Sync + 'static,
{
  fn new(
    system: &StreamSystem,
    script: Script<In, Out>,
    op: impl FnOnce(Flow<In, In, NotUsed>) -> Flow<In, Out, NotUsed>,
  ) -> Self {
    let upstream = TestPublisher::manual_probe();
    let downstream = TestSubscriber::probe();
    let publisher = Source::from_publisher(upstream.clone())
      .via(op(Flow::from_function(|x: In| x).named("buh")))
      .run_with(&Sink::as_publisher(false), system)
      .expect("the stream runs");
    upstream.expect_subscription();
    publisher.subscribe(downstream.clone()).expect("subscribe");
    let downstream_subscription = downstream.expect_subscription();
    let remaining_demand = script.expected_output_count() + next_int(1, DEFAULT_MAXIMUM);
    Self {
      upstream,
      downstream,
      downstream_subscription,
      script,
      remaining_demand,
      pending_requests: 0,
      outstanding_demand: 0,
      completed: false,
      debug_log: vec![format!("starting with remainingDemand={remaining_demand}")],
    }
  }

  fn run(mut self) {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      self.debug_log.push(format!("running {}", self.script.debug()));
      self.request_next_demand();
      self.do_run();
    }));
    if let Err(failure) = outcome {
      eprintln!("Steps leading to failure:\n{}\nCurrentScript: {}", self.debug_log.join("\n"), self.script.debug());
      resume_unwind(failure);
    }
  }

  fn do_run(&mut self) {
    let mut idle_rounds = 0;
    while !self.script.completed() {
      assert!(idle_rounds <= MAX_IDLE_ROUNDS, "too many idle rounds");
      idle_rounds = if self.shake_it() { 0 } else { idle_rounds + 1 };
      self.advance();
    }
  }

  fn advance(&mut self) {
    let tie_break = random_bits() & 1 == 1;
    let may_provide_input = self.may_provide_input();
    let may_request_more = self.remaining_demand > 0;
    if may_provide_input && (!may_request_more || tie_break) {
      let (input, next_script) = self.script.provide_input();
      self.debug_log.push(format!("test environment produces [{input:?}]"));
      self.pending_requests -= 1;
      self.script = next_script;
      self.upstream.send_next(input);
    } else if may_request_more {
      self.request_next_demand();
    } else if !self.script.some_ins_pending() && !self.completed {
      self.debug_log.push(String::from("test environment completes"));
      self.upstream.send_complete();
      self.completed = true;
    }
  }

  fn may_provide_input(&self) -> bool {
    self.script.some_ins_pending()
      && self.pending_requests > 0
      && self.script.pending_outs() <= DEFAULT_MAXIMUM.cast_signed()
  }

  /// `shakeIt`: takes the signals of both probes and returns whether one of them moved the script.
  fn shake_it(&mut self) -> bool {
    let mut progressed = false;
    for event in self.upstream.receive_within(SHAKE_WAIT) {
      if let PublisherEvent::RequestMore(n) = event {
        self.debug_log.push(format!("operation requests {n}"));
        self.pending_requests += n;
        progressed = true;
      }
    }
    for event in self.downstream.receive_within(SHAKE_WAIT) {
      match event {
        | SubscriberEvent::OnNext(element) => {
          self.debug_log.push(format!("operation produces [{element:?}]"));
          assert!(self.outstanding_demand > 0, "operation produced while there was no demand");
          self.outstanding_demand -= 1;
          self.script = self.script.consume_output(element);
        },
        | SubscriberEvent::OnComplete => self.script = self.script.complete(),
        | SubscriberEvent::OnError(error) => panic!("operation failed: {error}"),
        | SubscriberEvent::OnSubscribe(_) => continue,
      }
      progressed = true;
    }
    progressed
  }

  /// `request(getNextDemand())`.
  fn request_next_demand(&mut self) {
    let max = self.remaining_demand.min(DEFAULT_MAXIMUM);
    let demand = if max == 1 { 1 } else { next_int(1, max) };
    self.remaining_demand -= demand;
    self.debug_log.push(format!("test environment requests {demand}"));
    self.downstream_subscription.request(demand as i64).expect("request");
    self.outstanding_demand += demand;
  }
}

/// The script runs behind the input boundary: its first request is the maximum of the input buffer
/// (`PhasedFusingActorMaterializer.scala:817-819`).
#[test]
fn the_first_request_is_the_size_of_the_input_buffer() {
  for max in [2, 16] {
    let system = StreamSystem::with_attributes(Attributes::input_buffer(2, max).expect("a valid buffer"));
    let runner = ActorScriptRunner::new(&system, Script::<i32, i32>::new([(vec![1], vec![1])]), |flow| flow);
    assert_eq!(runner.upstream.expect_event(), PublisherEvent::RequestMore(i64::from(max)));
  }
}

/// Lets the input boundary refill `max` times and expects `batch` as the size of every refill, the first time
/// after `batch` elements. Refills that come too early add up to at least one request too many.
fn expect_refills(max: u32, batch: i64) {
  let system = StreamSystem::with_attributes(Attributes::input_buffer(1, max).expect("a valid buffer"));
  let runner = ActorScriptRunner::new(&system, Script::<i64, i64>::new([(vec![1], vec![1])]), |flow| flow);
  let refills = i64::from(max);
  runner.downstream_subscription.request(refills * batch).expect("request");
  assert_eq!(runner.upstream.expect_event(), PublisherEvent::RequestMore(i64::from(max)), "prefetch");
  for refill in 0..refills {
    for element in refill * batch..(refill + 1) * batch {
      runner.upstream.send_next(element);
      runner.downstream.expect_next(element);
    }
    assert_eq!(runner.upstream.expect_event(), PublisherEvent::RequestMore(batch), "refill {refill}");
  }
  runner.upstream.send_complete();
  runner.downstream.expect_complete();
  assert_eq!(runner.upstream.receive_within(Duration::ZERO), [], "requests beyond the refills");
}

/// Each refill requests half of the input buffer, and at least one element, once that many elements have left
/// it (`ActorGraphInterpreter.scala:174-175,214-218`).
#[test]
fn each_refill_is_half_of_the_input_buffer() {
  for (max, batch) in [(1, 1), (2, 1), (4, 2), (16, 8)] {
    expect_refills(max, batch);
  }
}

/// Negative control: a boundary that refills half of its buffer fails where the whole buffer is expected.
#[test]
#[should_panic(expected = "refill 0")]
fn a_refill_of_another_size_is_detected() {
  expect_refills(16, 16);
}

/// Negative control: an operator that produces another element than the script fails the run.
#[test]
#[should_panic(expected = "unexpected output")]
fn an_unexpected_element_fails_the_run() {
  let system = StreamSystem::start();
  run_script(&system, Script::new([(vec![1], vec![2])]), |flow| flow);
}
