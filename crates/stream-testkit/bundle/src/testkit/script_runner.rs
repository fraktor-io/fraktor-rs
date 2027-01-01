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

//! `ScriptedTest.ScriptRunner` and `runScript`
//! (`stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala:140-261`).

use std::{
  fmt,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::Arc,
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_stream_kernel::kernel::{attributes::Attributes, operators::FlowStage, traversal::NotUsed};

use super::{LinearStreamProbe, ProbeSignal, Script, UpstreamSignal};

#[cfg(test)]
mod script_runner_mbt_test;

/// `runScript`'s default `maximumOverrun`, `maximumRequest` and `maximumBuffer`.
const DEFAULT_MAXIMUM: usize = 3;
/// `doRun` fails after this many rounds without any signal.
const MAX_IDLE_ROUNDS: usize = 250;

/// Drives `operators` with random demand and input timing while checking each output against a
/// [`Script`] (`ScriptedTest.ScriptRunner`).
///
/// The operators run on a [`LinearStreamProbe`] between a manual upstream and a downstream probe,
/// in place of upstream `ChainSetup`'s `TestPublisher` / `TestSubscriber` pair. Every upstream pull
/// counts as one requested element. Randomness comes from a seeded generator; the seed is part of
/// the failure report so a failing run can be replayed with [`Self::with_seed`].
pub struct ScriptRunner<In, Out> {
  probe: LinearStreamProbe<In, Out>,
  current_script: Script<In, Out>,
  maximum_request: usize,
  maximum_buffer: usize,
  remaining_demand: usize,
  pending_requests: usize,
  outstanding_demand: usize,
  completed: bool,
  random_state: u64,
  debug_log: Vec<String>,
}

impl<In, Out> ScriptRunner<In, Out>
where
  In: Clone + fmt::Debug + Send + 'static,
  Out: Clone + PartialEq + fmt::Debug + Send + 'static,
{
  /// Runs `script` against `operators` with the default limits (`ScriptedTest.runScript`).
  ///
  /// # Panics
  ///
  /// Panics with the steps leading to the failure if the operators diverge from `script`.
  pub fn run_script(script: Script<In, Out>, operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>) {
    Self::new(script, operators, DEFAULT_MAXIMUM, DEFAULT_MAXIMUM, DEFAULT_MAXIMUM).run();
  }

  /// Creates a runner seeded from the clock (`new ScriptRunner(op, settings, script,
  /// maximumOverrun, maximumRequest, maximumBuffer)`).
  ///
  /// # Panics
  ///
  /// Panics if `maximum_overrun` is less than two.
  #[must_use]
  pub fn new(
    script: Script<In, Out>,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    maximum_overrun: usize,
    maximum_request: usize,
    maximum_buffer: usize,
  ) -> Self {
    let seed = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_nanos() as u64);
    Self::with_seed(script, operators, maximum_overrun, maximum_request, maximum_buffer, seed)
  }

  /// Creates a runner whose random choices are reproducible from `seed`.
  ///
  /// # Panics
  ///
  /// Panics if `maximum_overrun` is less than two.
  #[must_use]
  pub fn with_seed(
    script: Script<In, Out>,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    maximum_overrun: usize,
    maximum_request: usize,
    maximum_buffer: usize,
    seed: u64,
  ) -> Self {
    assert!(maximum_overrun > 1, "maximum_overrun must exceed one");
    let mut runner = Self {
      probe: LinearStreamProbe::manual(operators, &Attributes::none()),
      current_script: script,
      maximum_request,
      maximum_buffer,
      remaining_demand: 0,
      pending_requests: 0,
      outstanding_demand: 0,
      completed: false,
      random_state: initial_random_state(seed),
      debug_log: Vec::new(),
    };
    runner.remaining_demand = runner.current_script.expected_output_count() + runner.next_int(1, maximum_overrun);
    runner.debug_log.push(format!("starting with seed={seed}, remainingDemand={}", runner.remaining_demand));
    runner
  }

  /// Runs the script to completion (`ScriptRunner.run`).
  ///
  /// # Panics
  ///
  /// Panics if `maximum_request` is zero. Reports the steps leading to failure if the operators diverge or
  /// make no progress for 250 rounds.
  pub fn run(mut self) {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let script = self.current_script.debug();
      self.debug_log.push(format!("running {script}"));
      let demand = self.next_demand();
      self.request(demand);
      self.do_run();
    }));
    if let Err(payload) = outcome {
      self.probe.shutdown();
      let cause = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()));
      let Some(cause) = cause else { resume_unwind(payload) };
      panic!(
        "{cause}\nSteps leading to failure:\n{}\nCurrentScript: {}",
        self.debug_log.join("\n"),
        self.current_script.debug()
      );
    }
  }

  fn do_run(&mut self) {
    let mut idle_rounds = 0;
    while !self.current_script.completed() {
      assert!(idle_rounds <= MAX_IDLE_ROUNDS, "too many idle rounds");
      idle_rounds = if self.shake_it() { 0 } else { idle_rounds + 1 };
      if self.current_script.completed() {
        break;
      }
      self.advance();
    }
  }

  fn advance(&mut self) {
    let tie_break = self.next_u64() & 1 == 1;
    if self.may_provide_input() && (!self.may_request_more() || tie_break) {
      let (input, next_script) = self.current_script.provide_input();
      self.debug_log.push(format!("test environment produces [{input:?}]"));
      self.pending_requests -= 1;
      self.current_script = next_script;
      self.probe.send_next(input);
    } else if self.may_request_more() && (!self.may_provide_input() || !tie_break) {
      let demand = self.next_demand();
      self.request(demand);
    } else if !self.current_script.some_ins_pending() && !self.completed {
      self.debug_log.push(String::from("test environment completes"));
      self.probe.send_complete();
      self.completed = true;
    }
  }

  /// Drains the signals both probes received (`ScriptRunner.shakeIt`); `true` if any arrived.
  fn shake_it(&mut self) -> bool {
    let mut progressed = false;
    while let Some(signal) = self.probe.poll_upstream_signal() {
      if matches!(signal, UpstreamSignal::Request) {
        self.debug_log.push(String::from("operation requests 1"));
        self.pending_requests += 1;
        progressed = true;
      }
    }
    while let Some(signal) = self.probe.poll_signal() {
      progressed = true;
      match signal {
        | ProbeSignal::Next(element) => {
          let element = UserValue::new(element);
          self.debug_log.push(format!("operation produces [{:?}]", *element));
          assert!(self.outstanding_demand > 0, "operation produced while there was no demand");
          self.outstanding_demand -= 1;
          self.current_script = self.current_script.consume_output(element.into_inner());
        },
        | ProbeSignal::Complete => self.current_script = self.current_script.complete(),
        | ProbeSignal::Error(error) => panic!("operation failed: {}", *UserValue::new(error)),
      }
    }
    progressed
  }

  fn may_provide_input(&self) -> bool {
    self.current_script.some_ins_pending()
      && self.pending_requests > 0
      && self.current_script.pending_outs().max(0).cast_unsigned() <= self.maximum_buffer
  }

  const fn may_request_more(&self) -> bool {
    self.remaining_demand > 0
  }

  /// `ScriptRunner.getNextDemand`.
  fn next_demand(&mut self) -> usize {
    let max = self.remaining_demand.min(self.maximum_request);
    assert!(max > 0, "maximum_request must be positive");
    if max == 1 {
      self.remaining_demand = 0;
      return 1;
    }
    let demand = self.next_int(1, max);
    self.remaining_demand -= demand;
    demand
  }

  fn request(&mut self, demand: usize) {
    self.debug_log.push(format!("test environment requests {demand}"));
    self.probe.request(demand as u64);
    self.outstanding_demand += demand;
  }

  /// Samples the nonempty range `[low, high)` (`ThreadLocalRandom.nextInt`).
  fn next_int(&mut self, low: usize, high: usize) -> usize {
    low + (self.next_u64() % (high - low) as u64) as usize
  }

  /// xorshift64* (`ThreadLocalRandom` stand-in without an external dependency).
  fn next_u64(&mut self) -> u64 {
    let mut x = self.random_state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    self.random_state = x;
    x.wrapping_mul(0x2545_F491_4F6C_DD1D)
  }
}

/// Maps every seed to a distinct non-zero xorshift64* state (adding a constant is a bijection; the
/// single seed that lands on zero is moved to one).
const fn initial_random_state(seed: u64) -> u64 {
  match seed.wrapping_add(0x9E37_79B9_7F4A_7C15) {
    | 0 => 1,
    | state => state,
  }
}
