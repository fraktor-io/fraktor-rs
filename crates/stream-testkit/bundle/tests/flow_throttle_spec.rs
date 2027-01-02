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

//! Port of `stream-tests/.../scaladsl/FlowThrottleSpec.scala` (#1893).
//!
//! The original waits on the wall clock; here the probe's clock is advanced by hand and an
//! expectation advances it through the due timers for at most the testkit's 3 seconds, so
//! `expectNoMessage(d)` and `expectNext` keep their timing meaning without sleeping.

extern crate fraktor_actor;

use std::{collections::BTreeMap, error::Error, fmt, ops::RangeInclusive, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::{
    throttle::{
      RateExceededError, ThrottleMode,
      ThrottleMode::{Enforcing, Shaping},
      ThrottleStage,
    },
    StageTimerRegistry,
  },
  error::StreamError,
  stage::StageLogic,
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};

type Build = Box<dyn FnOnce(usize, usize, usize, &StageTimerRegistry) -> StageLogic>;

const AUTOMATIC: i32 = -1;

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn throttle(cost: i32, per: Duration, burst: i32, mode: ThrottleMode) -> Build {
  throttle_with(ThrottleStage::<i32>::per_element(cost, per, burst, mode).expect("valid rate"))
}

fn throttle_with<T: Send + 'static>(stage: ThrottleStage<T>) -> Build {
  Box::new(move |id, in_conn, out_conn, registry| {
    stage.build_stage_logic(id, in_conn, out_conn, registry).expect("throttle logic")
  })
}

fn throttle_cost(
  cost: i32,
  per: Duration,
  burst: i32,
  f: impl Fn(&i32) -> Result<i32, StreamError> + Send + Sync + 'static,
  mode: ThrottleMode,
) -> Build {
  throttle_with(ThrottleStage::new(cost, per, burst, f, mode).expect("valid rate"))
}

fn ops(stages: Vec<Build>) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| stages.into_iter().fold(chain, |chain, build| chain.via(build))
}

fn source(range: RangeInclusive<i32>) -> Vec<Result<i32, StreamError>> {
  range.map(Ok).collect()
}

/// `RuntimeException` (`FlowThrottleSpec.scala:341`).
#[derive(Debug)]
struct RuntimeException(&'static str);

impl fmt::Display for RuntimeException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeException {}

fn ex() -> StreamError {
  StreamError::from_error(RuntimeException("boom"))
}

/// `n => if (n == at) throw ex else 1`.
fn throw_at(n: i32, at: i32, ex: &StreamError) -> Result<i32, StreamError> {
  if n == at {
    Err(ex.clone())
  } else {
    Ok(1)
  }
}

/// `runWith(Sink.seq)`: requests everything and returns the elements or the failure.
fn run_to_seq<S: Send + 'static>(probe: &mut AsyncTimeProbe<S, i32>) -> Result<Vec<i32>, StreamError> {
  probe.request(u64::MAX / 2);
  let mut elements = Vec::new();
  loop {
    match probe.next_signal_within(Duration::from_secs(60)) {
      | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
      | Some(AsyncTimeSignal::Complete) => return Ok(elements),
      | Some(AsyncTimeSignal::Error(error)) => return Err(error),
      | None => panic!("stream did not finish, got {elements:?}"),
    }
  }
}

/// `runFold` of `(elapsed, element)`: the virtual time each element arrived at.
fn arrival_times(probe: &mut AsyncTimeProbe<i32, i32>) -> Vec<(Duration, i32)> {
  probe.request(u64::MAX / 2);
  let mut arrivals = Vec::new();
  loop {
    match probe.next_signal_within(Duration::from_secs(5)) {
      | Some(AsyncTimeSignal::Next(element)) => arrivals.push((probe.elapsed(), element)),
      | Some(AsyncTimeSignal::Complete) => return arrivals,
      | other => panic!("unexpected {other:?}"),
    }
  }
}

fn one_per_interval(arrivals: &[(Duration, i32)], interval: Duration) -> bool {
  let start = arrivals[0].0;
  let mut per_interval: BTreeMap<u128, usize> = BTreeMap::new();
  for (at, _) in arrivals {
    let from_start = (*at - start).as_millis();
    let slot = (from_start + interval.as_millis() / 2) / interval.as_millis();
    *per_interval.entry(slot).or_default() += 1;
  }
  per_interval.values().all(|count| *count == 1)
}

// Throttle for single cost elements

#[test]
fn throttle_for_single_cost_elements_must_work_for_the_happy_case() {
  AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle(19, ms(1000), AUTOMATIC, Shaping)]))
    .request(5)
    .expect_next_n(1..=5)
    .expect_complete();
}

#[test]
fn throttle_for_single_cost_elements_must_accept_very_high_rates() {
  AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle(1, Duration::from_nanos(1), 0, Shaping)]))
    .request(5)
    .expect_next_n(1..=5)
    .expect_complete();
}

#[test]
fn throttle_for_single_cost_elements_must_accept_very_low_rates() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![throttle(1, Duration::from_secs(100 * 24 * 3600), 1, Shaping)]),
  );
  probe.request(5).expect_next(1).expect_no_message(ms(100)).cancel();
  assert_eq!(probe.registry().queued(), 0, "cancel releases the 100 days timer");
}

#[test]
fn throttle_for_single_cost_elements_must_work_if_there_are_two_throttles_in_different_streams() {
  let shared_throttle =
    ThrottleStage::<i32>::per_element(1, Duration::from_secs(24 * 3600), 1, Enforcing).expect("valid rate");
  let mut first = AsyncTimeProbe::<i32, i32>::from_elements(
    vec![Ok(1)],
    ops(vec![throttle_with(shared_throttle.clone()), throttle_with(shared_throttle.clone())]),
  );
  assert_eq!(run_to_seq(&mut first).expect("first stream"), vec![1]);
  let mut second = AsyncTimeProbe::<i32, i32>::from_elements(
    vec![Ok(2)],
    ops(vec![throttle_with(shared_throttle.clone()), throttle_with(shared_throttle)]),
  );
  assert_eq!(run_to_seq(&mut second).expect("second stream"), vec![2]);
}

#[test]
fn throttle_for_single_cost_elements_must_emit_single_element_per_tick() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, ops(vec![throttle(1, ms(300), 0, Shaping)]));
  probe.request(20);
  probe.send_next(1).expect_no_message(ms(150)).expect_next(1);
  probe.send_next(2).expect_no_message(ms(150)).expect_next(2);
  probe.send_complete().expect_complete();
}

#[test]
fn throttle_for_single_cost_elements_must_not_send_downstream_if_upstream_does_not_emit_element() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, ops(vec![throttle(1, ms(300), 0, Shaping)]));
  probe.request(2);
  probe.send_next(1).expect_next(1);
  probe.expect_no_message(ms(300));
  probe.send_next(2).expect_next(2);
  probe.send_complete();
}

#[test]
fn throttle_for_single_cost_elements_must_cancel_when_downstream_cancels() {
  let mut probe =
    AsyncTimeProbe::<i32, i32>::from_elements(source(1..=10), ops(vec![throttle(1, ms(300), 0, Shaping)]));
  probe.cancel();
  assert!(probe.upstream_cancellation().is_some(), "cancellation reaches the source");
}

#[test]
fn throttle_for_single_cost_elements_must_send_elements_downstream_as_soon_as_time_comes() {
  let interval = ms(500);
  let mut probe =
    AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle(1, interval, AUTOMATIC, Shaping)]));
  let arrivals = arrival_times(&mut probe);
  assert_eq!(arrivals.iter().map(|(_, n)| *n).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
  assert!(one_per_interval(&arrivals, interval), "{arrivals:?}");
}

#[test]
fn throttle_for_single_cost_elements_must_burst_according_to_its_maximum_if_enough_time_passed() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, ops(vec![throttle(1, ms(200), 5, Shaping)]));
  probe.request(5);
  for n in 1..=5 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![1, 2, 3, 4, 5]);
  probe.request(5).expect_no_message(ms(1200));
  for n in 7..=11 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![7, 8, 9, 10, 11]);
  probe.cancel();
}

#[test]
fn throttle_for_single_cost_elements_must_burst_some_elements_if_have_enough_time() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(2, ops(vec![throttle(1, ms(200), 5, Shaping)]));
  probe.request(5);
  for n in 1..=5 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![1, 2, 3, 4, 5]);
  probe.request(1).send_next(6).expect_no_message(ms(100)).expect_next(6);
  probe.expect_no_message(ms(500));
  probe.request(5);
  for n in 7..=10 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(100), 2), vec![7, 8]);
  probe.cancel();
}

#[test]
fn throttle_for_single_cost_elements_must_throw_exception_when_exceeding_throughput_in_enforced_mode() {
  let mut within_burst =
    AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle(1, ms(200), 5, Enforcing)]));
  assert_eq!(run_to_seq(&mut within_burst).expect("burst of 5"), vec![1, 2, 3, 4, 5]);
  let mut beyond_burst =
    AsyncTimeProbe::<i32, i32>::from_elements(source(1..=6), ops(vec![throttle(1, ms(200), 5, Enforcing)]));
  let error = run_to_seq(&mut beyond_burst).expect_err("sixth element exceeds the rate");
  assert!(error.downcast_ref::<RateExceededError>().is_some(), "{error}");
}

#[test]
fn throttle_for_single_cost_elements_must_properly_combine_shape_and_throttle_modes() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![throttle(1, ms(100), 5, Shaping), throttle(1, ms(100), 5, Enforcing)]),
  )
  .request(5)
  .expect_next_n(1..=5)
  .expect_complete();
}

// Throttle for various cost elements

#[test]
fn throttle_for_various_cost_elements_must_work_for_happy_case() {
  AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle_cost(1, ms(100), 0, |_| Ok(1), Shaping)]))
    .request(5)
    .expect_next_n(1..=5)
    .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_emit_elements_according_to_cost() {
  let list: Vec<Vec<u8>> = (1..=4).map(|n| (0..n * 2).map(|b| b as u8).collect()).collect();
  let stage = ThrottleStage::new(2, ms(200), 0, |bytes: &Vec<u8>| Ok(bytes.len() as i32), Shaping).expect("valid rate");
  let mut probe = AsyncTimeProbe::<Vec<u8>, Vec<u8>>::from_elements(
    list.iter().cloned().map(Ok).collect(),
    ops(vec![throttle_with(stage)]),
  );
  probe.request(4).expect_next(list[0].clone());
  probe.expect_no_message(ms(300)).expect_next(list[1].clone());
  probe.expect_no_message(ms(500)).expect_next(list[2].clone());
  probe.expect_no_message(ms(700)).expect_next(list[3].clone());
  probe.expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_not_send_downstream_if_upstream_does_not_emit_element() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(
    2,
    ops(vec![throttle_cost(2, ms(300), 0, |n| Ok(*n), Shaping)]),
  );
  probe.request(2);
  probe.send_next(1).expect_next(1);
  probe.expect_no_message(ms(300));
  probe.send_next(2).expect_next(2);
  probe.send_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_cancel_when_downstream_cancels() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=10),
    ops(vec![throttle_cost(2, ms(200), 0, |n| Ok(*n), Shaping)]),
  );
  probe.cancel();
  assert!(probe.upstream_cancellation().is_some(), "cancellation reaches the source");
}

#[test]
fn throttle_for_various_cost_elements_must_send_elements_downstream_as_soon_as_time_comes() {
  let interval = ms(500);
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![throttle_cost(2, interval, AUTOMATIC, |_| Ok(2), Shaping)]),
  );
  let arrivals = arrival_times(&mut probe);
  assert_eq!(arrivals.iter().map(|(_, n)| *n).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
  assert!(one_per_interval(&arrivals, interval), "{arrivals:?}");
}

#[test]
fn throttle_for_various_cost_elements_must_burst_according_to_its_maximum_if_enough_time_passed() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(
    2,
    ops(vec![throttle_cost(2, ms(400), 5, |_| Ok(1), Shaping)]),
  );
  probe.request(5);
  for n in 1..=5 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![1, 2, 3, 4, 5]);
  probe.request(1).send_next(6).expect_no_message(ms(100)).expect_next(6);
  probe.request(5).expect_no_message(ms(1200));
  for n in 7..=11 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![7, 8, 9, 10, 11]);
  probe.cancel();
}

#[test]
fn throttle_for_various_cost_elements_must_burst_some_elements_if_have_enough_time() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(
    2,
    ops(vec![throttle_cost(2, ms(400), 5, |e| Ok(if *e < 9 { 1 } else { 20 }), Shaping)]),
  );
  probe.request(5);
  for n in 1..=5 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(300), 5), vec![1, 2, 3, 4, 5]);
  probe.request(1).send_next(6).expect_no_message(ms(100)).expect_next(6);
  probe.expect_no_message(ms(500));
  probe.request(5);
  for n in 7..=9 {
    probe.send_next(n);
  }
  assert_eq!(probe.receive_within(ms(200), 2), vec![7, 8]);
  probe.cancel();
}

#[test]
fn throttle_for_various_cost_elements_must_throw_exception_when_exceeding_throughput_in_enforced_mode() {
  let mut within_burst = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=4),
    ops(vec![throttle_cost(2, ms(200), 10, |n| Ok(*n), Enforcing)]),
  );
  assert_eq!(run_to_seq(&mut within_burst).expect("burst of 10"), vec![1, 2, 3, 4]);
  let mut beyond_burst = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=6),
    ops(vec![throttle_cost(2, ms(200), 0, |n| Ok(*n), Enforcing)]),
  );
  let error = run_to_seq(&mut beyond_burst).expect_err("no burst in enforcing mode");
  assert!(error.downcast_ref::<RateExceededError>().is_some(), "{error}");
}

#[test]
fn throttle_for_various_cost_elements_must_properly_combine_shape_and_enforce_modes() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![throttle_cost(2, ms(200), 0, |n| Ok(*n), Shaping), throttle(1, ms(100), 5, Enforcing)]),
  )
  .request(5)
  .expect_next_n(1..=5)
  .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_stop_on_cost_calculation_function_exception_with_explicit_stopping_decider()
{
  let ex = ex();
  let thrown = ex.clone();
  let stage = ThrottleStage::new(1, Duration::from_secs(1), 100, move |n: &i32| throw_at(*n, 3, &thrown), Shaping)
    .expect("valid rate")
    .with_supervision_decider(SupervisionDecider::stopping());
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(source(1..=5), ops(vec![throttle_with(stage)]));
  probe.request(5).expect_next_n([1, 2]);
  let error = probe.expect_error();
  assert!(error.same_instance(&ex), "expected {ex:?}, got {error:?}");
}

#[test]
fn throttle_for_various_cost_elements_must_stop_on_cost_calculation_function_exception_by_default() {
  let ex = ex();
  let thrown = ex.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![throttle_cost(1, Duration::from_secs(1), 100, move |n| throw_at(*n, 3, &thrown), Shaping)]),
  );
  probe.request(5).expect_next_n([1, 2]);
  let error = probe.expect_error();
  assert!(error.same_instance(&ex), "expected {ex:?}, got {error:?}");
}

fn supervised(decider: SupervisionDecider, at: i32, mode: ThrottleMode) -> Build {
  throttle_with(
    ThrottleStage::new(1, Duration::from_secs(1), 100, move |n: &i32| throw_at(*n, at, &ex()), mode)
      .expect("valid rate")
      .with_supervision_decider(decider),
  )
}

#[test]
fn throttle_for_various_cost_elements_must_resume_on_cost_calculation_function_exception_in_shaping_mode() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![supervised(SupervisionDecider::resuming(), 3, Shaping)]),
  )
  .request(5)
  .expect_next_n([1, 2, 4, 5])
  .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_resume_and_complete_when_the_last_element_fails_cost_calculation() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![supervised(SupervisionDecider::resuming(), 5, Shaping)]),
  )
  .request(5)
  .expect_next_n([1, 2, 3, 4])
  .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_resume_on_cost_calculation_function_exception_in_enforcing_mode() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![supervised(SupervisionDecider::resuming(), 3, Enforcing)]),
  )
  .request(5)
  .expect_next_n([1, 2, 4, 5])
  .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_restart_on_cost_calculation_function_exception_like_resume() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    source(1..=5),
    ops(vec![supervised(SupervisionDecider::restarting(), 3, Shaping)]),
  )
  .request(5)
  .expect_next_n([1, 2, 4, 5])
  .expect_complete();
}

#[test]
fn throttle_for_various_cost_elements_must_work_for_real_scenario_with_automatic_burst_size() {
  // Source.actorRef(bufferSize = 100000) ~> throttle(300, 1 s) ~> Sink.foreach: the test
  // feeds about 200 elements/s, then about 600 elements/s between 3 s and 5 s, and checks
  // the rate seen downstream over windows of at least 500 ms.
  //
  // The original is a TimingTest whose maxima hold only because `Thread.sleep(5)` overshoots
  // on the JVM. On the exact virtual clock a window may also carry one element of the input
  // rate and the 30-token automatic burst (100 ms at 300/s), so each maximum here allows that
  // burst over the 500 ms window (+60/s) and one extra element (+2/s). The minima are the
  // original's. The case is not counted as ported (ledger `tests_not_counted`).
  const BURST_ALLOWANCE: f64 = 62.0;
  // The input buffer stands for the queue of the original, which has room for 100000 elements
  // (`FlowThrottleSpec.scala:415`). The size of an input buffer is a power of two.
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_input_buffer(
    1 << 17,
    ops(vec![throttle(300, ms(1000), AUTOMATIC, Shaping)]),
  );
  probe.request(u64::MAX / 2);
  let (mut min_rate, mut max_rate) = (0.0_f64, 200.0_f64);
  let mut window_start = probe.elapsed();
  let mut window_count = 0_u32;
  let mut check = |probe: &mut AsyncTimeProbe<i32, i32>, min_rate: f64, max_rate: f64| {
    let now = probe.elapsed();
    let arrived = probe.received_elements().len() as u32;
    window_count += arrived;
    let window = (now - window_start).as_millis();
    if arrived > 0 && window >= 500 {
      let rate = f64::from(window_count) * 1000.0 / window as f64;
      assert!(rate >= min_rate, "too low rate {rate} at {now:?}, expected min {min_rate}");
      assert!(rate <= max_rate + BURST_ALLOWANCE, "too high rate {rate} at {now:?}, expected max {max_rate}");
      window_start = now;
      window_count = 0;
    }
  };
  for n in 1..=2700 {
    let elapsed_ms = probe.elapsed().as_millis();
    if (500..=3000).contains(&elapsed_ms) {
      min_rate = 100.0;
    } else if (3000..=5000).contains(&elapsed_ms) {
      max_rate = 350.0;
      if elapsed_ms > 4000 {
        min_rate = 250.0;
      }
    } else if elapsed_ms > 5000 && elapsed_ms <= 8500 {
      min_rate = 100.0;
    } else if elapsed_ms > 10000 {
      max_rate = 200.0;
    }
    probe.send_next(n);
    let sleeps = !(3000..=5000).contains(&elapsed_ms) || n % 3 == 0;
    if sleeps {
      for _ in 0..5 {
        probe.advance(ms(1));
        check(&mut probe, min_rate, max_rate);
      }
    }
  }
  probe.send_complete();
  loop {
    match probe.next_signal_within(Duration::from_secs(20)) {
      | Some(AsyncTimeSignal::Complete) => break,
      | Some(AsyncTimeSignal::Next(_)) => {},
      | other => panic!("expected completion, got {other:?}"),
    }
  }
}
