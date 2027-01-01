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

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use alloc::{sync, task};
use core::future::{pending, poll_fn, Future};
use core::mem;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};

use fraktor_actor_domain::pattern::ResetTimeoutBackoff;
use fraktor_actor_port::{Clock, ExecutionFailure};
use portable_atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::pattern::circuit_breaker::CircuitBreaker;
use crate::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings,
  error::{CircuitBreakerError, CircuitBreakerRefusal, CircuitBreakerSettingsError},
  CircuitBreakerShared, WeakCircuitBreaker,
};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::FailingReports;

struct Flag(AtomicBool);

impl Cancellable for Flag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

struct ReleaseOnCancel(Mutex<Option<Arc<dyn SchedulerTask>>>);

impl Cancellable for ReleaseOnCancel {
  fn cancel(&self) -> bool {
    let task = self.0.lock().take();
    task.is_some()
  }

  fn is_cancelled(&self) -> bool {
    self.0.lock().is_none()
  }
}

struct Recorded {
  delay: Duration,
  task: Arc<dyn SchedulerTask>,
  cancel: Arc<Flag>,
}

/// Keeps every one-shot task until the test runs or drops it, or refuses
/// every task once told to.
#[derive(Default)]
struct RecordingScheduler {
  tasks: Mutex<Vec<Recorded>>,
  refuses: AtomicBool,
  release_on_cancel: AtomicBool,
  released: Mutex<Option<Arc<ReleaseOnCancel>>>,
  /// Runs each task as it is scheduled too, as a zero delay on an inline
  /// executor does.
  runs_inline: AtomicBool,
}

impl RecordingScheduler {
  fn refuse(&self) {
    self.refuses.store(true, Ordering::SeqCst);
  }

  fn delays(&self) -> Vec<Duration> {
    self.tasks.lock().iter().map(|recorded| recorded.delay).collect()
  }

  fn run(&self, index: usize) {
    let task = Arc::clone(&self.tasks.lock()[index].task);
    task.run();
  }

  fn is_cancelled(&self, index: usize) -> bool {
    self.tasks.lock()[index].cancel.is_cancelled()
  }

  fn clear(&self) {
    let tasks = mem::take(&mut *self.tasks.lock());
    drop(tasks);
  }
}

impl Scheduler for RecordingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if self.refuses.load(Ordering::SeqCst) {
      return Err(ScheduleError::DelayTooLong(String::from("refused")));
    }
    if self.release_on_cancel.load(Ordering::SeqCst) {
      let handle = Arc::new(ReleaseOnCancel(Mutex::new(Some(task))));
      let previous = self.released.lock().replace(Arc::clone(&handle));
      drop(previous);
      return Ok(handle);
    }
    let cancel = Arc::new(Flag(AtomicBool::new(false)));
    self.tasks.lock().push(Recorded { delay, task: Arc::clone(&task), cancel: Arc::clone(&cancel) });
    if self.runs_inline.swap(false, Ordering::SeqCst) {
      task.run();
    }
    Ok(cancel)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
  fn set(&self, at: Duration) {
    self.0.store(u64::try_from(at.as_nanos()).expect("a short test"), Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct Fixture {
  scheduler: Arc<RecordingScheduler>,
  clock: Arc<ManualClock>,
  breaker: CircuitBreaker,
}

fn fixture(settings: CircuitBreakerSettings) -> Fixture {
  let scheduler = Arc::new(RecordingScheduler::default());
  let clock = Arc::new(ManualClock::default());
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let breaker = CircuitBreaker::new(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    executor,
    settings,
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  Fixture { scheduler, clock, breaker }
}

fn untimed(max_failures: u32) -> CircuitBreakerSettings {
  CircuitBreakerSettings::new(max_failures, Duration::ZERO, Duration::from_secs(10))
}

fn timed(max_failures: u32) -> CircuitBreakerSettings {
  CircuitBreakerSettings::new(max_failures, Duration::from_secs(1), Duration::from_secs(10))
}

fn handle(shared: &Weak<CircuitBreakerShared>) -> CircuitBreaker {
  CircuitBreaker { shared: shared.upgrade().expect("a live breaker") }
}

#[test]
fn dropping_the_breaker_releases_it_while_its_reset_timer_waits() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  breaker.fail().unwrap();
  assert!(breaker.is_open());
  assert_eq!(scheduler.delays(), [Duration::from_secs(10)]);
  let shared = Arc::downgrade(&breaker.shared);

  drop(breaker);

  assert!(shared.upgrade().is_none(), "the reset timer keeps only a weak reference");
  scheduler.run(0);
}

#[test]
fn dropping_the_breaker_and_its_call_releases_them_while_the_call_timer_waits() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let call = breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>()));
  let shared = Arc::downgrade(&breaker.shared);

  drop(breaker);
  assert!(shared.upgrade().is_some(), "the running call holds its breaker");
  drop(call);

  assert!(shared.upgrade().is_none(), "the call timer keeps only a weak reference");
  scheduler.run(0);
}

#[test]
fn listeners_call_back_into_the_breaker() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  let shared = Arc::downgrade(&breaker.shared);
  let seen: Arc<Mutex<Vec<(bool, u32)>>> = Arc::default();
  breaker.on_open({
    let shared = shared.clone();
    let seen = Arc::clone(&seen);
    move || {
      let breaker = handle(&shared);
      seen.lock().push((breaker.is_open(), breaker.current_failure_count()));
      breaker.succeed().unwrap();
    }
  });
  breaker.on_half_open(move || {
    let probe = handle(&shared).call_with_sync_circuit_breaker(|| Ok::<_, ()>(7));
    assert_eq!(probe, Ok(7), "a half-open listener's own call is the probe");
  });

  breaker.fail().unwrap();
  assert_eq!(*seen.lock(), [(true, 1)]);
  assert!(breaker.is_open(), "succeed() is ignored while open");

  scheduler.run(0);
  assert!(breaker.is_closed(), "the probe made by the half-open listener closed the breaker");
}

struct CallsBackOnDrop {
  breaker: Weak<CircuitBreakerShared>,
  drops: Arc<AtomicUsize>,
}

impl Drop for CallsBackOnDrop {
  fn drop(&mut self) {
    if let Some(shared) = self.breaker.upgrade() {
      let breaker = CircuitBreaker { shared };
      let _closed = breaker.is_closed();
      breaker.fail().unwrap();
    }
    self.drops.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn sync_return_includes_reentrant_drop_when_cancellation_releases_the_task() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(5));
  scheduler.release_on_cancel.store(true, Ordering::SeqCst);
  let drops = Arc::new(AtomicUsize::new(0));
  let guard = CallsBackOnDrop { breaker: Arc::downgrade(&breaker.shared), drops: Arc::clone(&drops) };
  let define = move |result: &Result<u8, CircuitBreakerError<()>>| {
    let _held = &guard;
    result.is_err()
  };
  assert_eq!(breaker.call_with_sync_circuit_breaker_defining_failure(|| Ok(1), define), Ok(1));
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert_eq!(breaker.current_failure_count(), 1);
  assert!(scheduler.released.lock().as_ref().unwrap().is_cancelled());
}

#[test]
fn weak_upgrade_tracks_live_owners_across_drop_sequences() {
  for sequence in 0_u32..256 {
    let Fixture { breaker, .. } = fixture(untimed(10));
    let weak = breaker.downgrade();
    let mut handles = Vec::from([breaker]);
    let mut owners = 1_usize;
    let mut failures = 0;
    for bit in 0..8 {
      if sequence & (1 << bit) == 0 {
        drop(handles.pop());
        owners = owners.saturating_sub(1);
      } else {
        let upgraded = weak.upgrade();
        assert_eq!(upgraded.is_some(), owners > 0, "sequence {sequence}, bit {bit}");
        if let Some(handle) = upgraded {
          handle.fail().unwrap();
          failures += 1;
          owners += 1;
          handles.push(handle);
        }
      }
      let live = weak.upgrade();
      assert_eq!(live.as_ref().map(CircuitBreaker::current_failure_count), (owners > 0).then_some(failures));
    }
    drop(handles);
    assert!(weak.upgrade().is_none());
  }
}

#[test]
fn a_failure_judgment_that_calls_back_on_drop_is_dropped_outside_the_lock() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(5));
  let drops = Arc::new(AtomicUsize::new(0));
  let guard = CallsBackOnDrop { breaker: Arc::downgrade(&breaker.shared), drops: Arc::clone(&drops) };
  let define = move |result: &Result<u8, CircuitBreakerError<()>>| {
    let _held = &guard;
    result.is_err()
  };

  assert_eq!(breaker.call_with_sync_circuit_breaker_defining_failure(|| Ok(1), define), Ok(1));
  assert!(scheduler.is_cancelled(0), "the body's completion cancels the call timer");
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the cancelled timer task still holds the judgment");

  scheduler.clear();
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert_eq!(breaker.current_failure_count(), 1, "the judgment's drop called back into the breaker");
}

#[test]
fn a_body_that_outlives_its_call_timeout_ends_with_the_timeout() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let mut call = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run(0);

  assert!(breaker.is_open(), "the timer counted the timeout as the failure that trips");
  match call.as_mut().poll(&mut context) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
}

#[test]
fn an_open_breaker_reports_the_time_left_on_its_backed_off_reset_timeout() {
  let settings =
    untimed(1).with_max_reset_timeout(Duration::from_secs(60)).with_exponential_backoff_factor(2.0).unwrap();
  let Fixture { scheduler, clock, breaker } = fixture(settings);
  breaker.fail().unwrap();
  clock.set(Duration::from_secs(3));

  let refused = breaker.call_with_sync_circuit_breaker(|| Ok::<_, ()>(()));
  let open = refused.unwrap_err();
  assert_eq!(
    open.as_open().map(|open| open.remaining_duration()),
    Some(Duration::from_secs(17)),
    "Pekko's remainingDuration reads the timeout already moved for the next opening"
  );
  assert_eq!(scheduler.delays(), [Duration::from_secs(10)], "the reset waits the timeout it opened with");
}

#[test]
fn a_half_open_breaker_refuses_with_no_time_left() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  breaker.fail().unwrap();
  scheduler.run(0);
  let _probe = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));

  let refused = breaker.call_with_sync_circuit_breaker(|| Ok::<_, ()>(()));
  assert_eq!(refused.unwrap_err().as_open().map(|open| open.remaining_duration()), Some(Duration::ZERO));
}

#[test]
fn settings_refuse_a_backoff_factor_below_one() {
  let error = untimed(1).with_exponential_backoff_factor(0.5).unwrap_err();
  assert_eq!(error, CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall(0.5));
  assert_eq!(error.to_string(), "exponentialBackoffFactor must be >= 1.0, was 0.5");
}

#[test]
fn settings_refuse_a_backoff_factor_that_is_not_a_number() {
  let error = untimed(1).with_exponential_backoff_factor(f64::NAN).unwrap_err();
  assert!(matches!(error, CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall(factor) if factor.is_nan()));
}

#[test]
fn settings_refuse_a_random_factor_outside_zero_to_one() {
  for factor in [1.5, -0.1] {
    let error = untimed(1).with_random_factor(factor).unwrap_err();
    assert_eq!(error, CircuitBreakerSettingsError::RandomFactorOutOfRange(factor));
  }
}

#[test]
fn settings_refuse_a_random_factor_that_is_not_a_number() {
  let error = untimed(1).with_random_factor(f64::NAN).unwrap_err();
  assert!(matches!(error, CircuitBreakerSettingsError::RandomFactorOutOfRange(factor) if factor.is_nan()));
}

#[test]
fn a_breaker_refuses_an_invalid_random_factor() {
  let Fixture { breaker, .. } = fixture(untimed(1));
  assert_eq!(breaker.with_random_factor(2.0).err(), Some(CircuitBreakerSettingsError::RandomFactorOutOfRange(2.0)));
}

#[test]
fn settings_accept_the_bounds_pekko_requires() {
  let settings = untimed(1)
    .with_exponential_backoff_factor(1.0)
    .unwrap()
    .with_random_factor(1.0)
    .unwrap()
    .with_random_factor(0.0)
    .unwrap();
  assert_eq!(settings.exponential_backoff_factor(), 1.0);
  assert_eq!(settings.random_factor(), 0.0);
}

#[test]
fn backed_off_breakers_are_fresh_breakers_without_listeners() {
  let Fixture { breaker, .. } = fixture(untimed(1));
  let opened = Arc::new(AtomicUsize::new(0));
  breaker.on_open({
    let opened = Arc::clone(&opened);
    move || {
      opened.fetch_add(1, Ordering::SeqCst);
    }
  });
  breaker.fail().unwrap();

  let backed_off = breaker.with_exponential_backoff(Duration::from_secs(60));
  assert!(backed_off.is_closed());
  assert_eq!(backed_off.settings().exponential_backoff_factor(), 2.0);
  backed_off.fail().unwrap();
  assert_eq!(opened.load(Ordering::SeqCst), 1, "the new breaker does not share the listeners");
}

#[test]
fn a_refused_call_timer_ends_the_call_before_its_body_runs() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  breaker.fail().unwrap();
  scheduler.run(0);
  scheduler.refuse();
  let ran = Arc::new(AtomicBool::new(false));

  let mut call = pin!(breaker.call_with_circuit_breaker({
    let ran = Arc::clone(&ran);
    move || {
      ran.store(true, Ordering::SeqCst);
      Ok(pending::<Result<(), ()>>())
    }
  }));
  match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(Err(CircuitBreakerError::Unscheduled(ScheduleError::DelayTooLong(_)))) => {},
    | other => panic!("expected the scheduler's refusal, got {other:?}"),
  }
  let sync = breaker.call_with_sync_circuit_breaker(|| {
    ran.store(true, Ordering::SeqCst);
    Ok::<_, ()>(())
  });

  assert!(!ran.load(Ordering::SeqCst), "neither body runs without its call timer");
  assert!(sync.unwrap_err().as_open().is_some(), "the refused probe stays taken, as in Pekko");
  breaker.succeed().unwrap();
  assert!(breaker.is_closed(), "succeed() moves the breaker on");
  let closed = breaker.call_with_sync_circuit_breaker(|| {
    ran.store(true, Ordering::SeqCst);
    Ok::<_, ()>(())
  });
  assert!(matches!(closed, Err(CircuitBreakerError::Unscheduled(_))));
  assert!(!ran.load(Ordering::SeqCst), "a closed breaker does not run the body either");
  assert_eq!(breaker.current_failure_count(), 0, "a refused call is not counted");
}

#[test]
fn a_call_timer_that_fires_while_the_body_completes_wins_the_one_completion() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(2));
  let judged = Arc::new(AtomicUsize::new(0));
  let successes = Arc::new(AtomicUsize::new(0));
  breaker.on_call_success({
    let successes = Arc::clone(&successes);
    move |_| {
      successes.fetch_add(1, Ordering::SeqCst);
    }
  });
  let body = {
    let scheduler = Arc::clone(&scheduler);
    move || {
      Ok(poll_fn(move |_| {
        scheduler.run(0);
        Poll::Ready(Ok::<(), ()>(()))
      }))
    }
  };
  let verdict = {
    let judged = Arc::clone(&judged);
    move |result: &Result<(), CircuitBreakerError<()>>| {
      judged.fetch_add(1, Ordering::SeqCst);
      result.is_err()
    }
  };

  let mut call = pin!(breaker.call_with_circuit_breaker_defining_failure(body, verdict));
  match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout(), "the timer settled the call first"),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
  assert_eq!(judged.load(Ordering::SeqCst), 1, "only the timer's outcome is judged");
  assert_eq!(breaker.current_failure_count(), 1, "the call counts once");
  assert_eq!(successes.load(Ordering::SeqCst), 0, "the body's success is not reported");
}

#[test]
fn the_backoff_rounds_each_multiplication_to_whole_nanoseconds() {
  let settings = untimed(1).with_exponential_backoff_factor(1.5).unwrap().with_random_factor(1.0).unwrap();
  let one = Duration::from_nanos(1);
  assert_eq!(settings.backoff_candidate(one, 0.5), Some(Duration::from_nanos(3)), "1ns * 1.5 is 2ns, 2ns * 1.5 is 3ns");
  assert_eq!(settings.backoff_candidate(one, 0.0), Some(Duration::from_nanos(2)), "1ns * 1.5 is 2ns, 2ns * 1.0 is 2ns");

  let mut backoff = ResetTimeoutBackoff::new(one, Duration::from_nanos(3));
  backoff.advance(settings.backoff_candidate(one, 0.5).unwrap());
  assert_eq!(backoff.current(), one, "a 3ns candidate is not below a 3ns maximum");
}

#[test]
fn the_backoff_rounding_keeps_a_whole_nanosecond_count() {
  let settings = untimed(1);
  let odd = Duration::from_nanos((1_u64 << 52) + 1);
  assert_eq!(
    settings.backoff_candidate(odd, 0.0),
    Some(odd),
    "Math.round keeps 2^52 + 1, adding 0.5 would round it up"
  );
  let limit = Duration::from_nanos(1_u64 << 62);
  assert_eq!(
    untimed(1).with_exponential_backoff_factor(2.0).unwrap().backoff_candidate(limit, 0.0),
    Some(Duration::from_nanos(i64::MAX as u64)),
    "a product of exactly 2^63 rounds to Long.MaxValue, as Scala's fromNanos does"
  );
}

#[test]
fn the_backoff_keeps_an_infinite_product_and_refuses_a_finite_one_beyond_range() {
  let ten = Duration::from_secs(10);
  let infinite = untimed(1).with_exponential_backoff_factor(f64::INFINITY).unwrap();
  assert_eq!(infinite.backoff_candidate(ten, 0.0), Some(ten), "Pekko keeps the current timeout for Duration.Inf");
  let huge = untimed(1).with_exponential_backoff_factor(1e9).unwrap();
  assert_eq!(
    huge.backoff_candidate(ten, 0.0),
    None,
    "1e19ns is finite and beyond Long.MaxValue, where fromNanos throws"
  );
  assert_eq!(untimed(1).backoff_candidate(Duration::MAX, 0.0), None, "a duration beyond Pekko's range is refused too");
}

/// Runs tasks inline and counts the failures reported to it.
#[derive(Default)]
struct ReportCounting {
  reports: AtomicUsize,
}

impl TaskExecutor for ReportCounting {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    self.reports.fetch_add(1, Ordering::SeqCst);
  }
}

fn reporting_fixture(settings: CircuitBreakerSettings) -> (Fixture, Arc<ReportCounting>) {
  let scheduler = Arc::new(RecordingScheduler::default());
  let clock = Arc::new(ManualClock::default());
  let executor = Arc::new(ReportCounting::default());
  let breaker = CircuitBreaker::new(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    settings,
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  (Fixture { scheduler, clock, breaker }, executor)
}

fn counting(breaker: &CircuitBreaker) -> Arc<AtomicUsize> {
  let opened = Arc::new(AtomicUsize::new(0));
  breaker.on_open({
    let opened = Arc::clone(&opened);
    move || {
      opened.fetch_add(1, Ordering::SeqCst);
    }
  });
  opened
}

fn remaining_of(breaker: &CircuitBreaker) -> Option<Duration> {
  breaker
    .call_with_sync_circuit_breaker(|| Ok::<_, ()>(()))
    .unwrap_err()
    .as_open()
    .map(|open| open.remaining_duration())
}

#[test]
fn a_refused_reset_leaves_the_backoff_and_the_open_listeners_alone() {
  let settings =
    untimed(1).with_max_reset_timeout(Duration::from_secs(60)).with_exponential_backoff_factor(2.0).unwrap();
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(settings);
  let opened = counting(&breaker);
  scheduler.refuse();

  let refusal = breaker.fail();

  let too_long = ScheduleError::DelayTooLong(String::from("refused"));
  assert_eq!(refusal, Err(CircuitBreakerRefusal::ResetTimer(too_long)));
  assert!(breaker.is_open(), "the breaker stays open, as Pekko's state swap comes before _enter");
  assert_eq!(opened.load(Ordering::SeqCst), 0, "Pekko's _enter throws before enter notifies the listeners");
  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the caller alone hears of it");
  assert_eq!(remaining_of(&breaker), Some(Duration::from_secs(10)), "the reset timeout is not backed off");
}

#[test]
fn a_backoff_beyond_range_keeps_the_reset_but_not_the_open_listeners() {
  let settings = untimed(1).with_exponential_backoff_factor(1e9).unwrap();
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(settings);
  let opened = counting(&breaker);

  assert_eq!(breaker.fail(), Err(CircuitBreakerRefusal::ResetTimeout(Duration::from_secs(10))));

  assert!(breaker.is_open());
  assert_eq!(scheduler.delays(), [Duration::from_secs(10)], "Pekko schedules the reset before the product throws");
  assert_eq!(opened.load(Ordering::SeqCst), 0, "the throw stops _enter before enter notifies the listeners");
  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the caller alone hears of it");
  assert_eq!(remaining_of(&breaker), Some(Duration::from_secs(10)), "the reset timeout is not backed off");
  scheduler.run(0);
  assert!(breaker.is_half_open(), "the scheduled reset still moves the breaker on");
}

#[test]
fn an_open_refusal_reads_the_time_left_after_its_listeners_ran() {
  let Fixture { breaker, clock, .. } = fixture(untimed(1));
  breaker.on_call_breaker_open({
    let clock = Arc::clone(&clock);
    move || clock.set(Duration::from_secs(3))
  });
  breaker.fail().unwrap();

  assert_eq!(remaining_of(&breaker), Some(Duration::from_secs(7)), "Pekko notifies, then computes remainingDuration");
}

#[test]
fn a_failure_judgment_that_panics_leaves_the_timer_to_carry_on() {
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(timed(1));
  let timeouts = Arc::new(AtomicUsize::new(0));
  breaker.on_call_timeout({
    let timeouts = Arc::clone(&timeouts);
    move |_| {
      timeouts.fetch_add(1, Ordering::SeqCst);
    }
  });
  let mut call = pin!(breaker.call_with_circuit_breaker_defining_failure(
    || Ok(pending::<Result<(), ()>>()),
    |_: &Result<(), CircuitBreakerError<()>>| -> bool { panic!("the judgment fails") },
  ));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run(0);

  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the callbacks of a timed call run on `parasitic`");
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "the timer still notifies the timeout");
  assert!(breaker.is_closed(), "a judgment that panicked counts the call neither way");
  assert_eq!(breaker.current_failure_count(), 0);
  match call.as_mut().poll(&mut context) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
}

/// A waker that panics when woken, after recording whether the breaker it
/// watches was open by then.
#[derive(Default)]
struct PanicsOnWake {
  breaker: Mutex<Option<Weak<CircuitBreakerShared>>>,
  open_when_woken: Mutex<Option<bool>>,
}

impl task::Wake for PanicsOnWake {
  fn wake(self: sync::Arc<Self>) {
    let breaker = self.breaker.lock().as_ref().and_then(Weak::upgrade);
    *self.open_when_woken.lock() = breaker.map(|shared| CircuitBreaker { shared }.is_open());
    panic!("the waker fails");
  }
}

/// A panic value whose drop panics again.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    panic!("the panic value fails to drop");
  }
}

fn count_timeouts(breaker: &CircuitBreaker) -> Arc<AtomicUsize> {
  let timeouts = Arc::new(AtomicUsize::new(0));
  breaker.on_call_timeout({
    let timeouts = Arc::clone(&timeouts);
    move |_| {
      timeouts.fetch_add(1, Ordering::SeqCst);
    }
  });
  timeouts
}

#[test]
fn a_waker_that_panics_does_so_after_the_timer_counted_the_timeout() {
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(timed(1));
  let timeouts = count_timeouts(&breaker);
  let mut call = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  let wake = sync::Arc::new(PanicsOnWake::default());
  *wake.breaker.lock() = Some(Arc::downgrade(&breaker.shared));
  let waker = Waker::from(sync::Arc::clone(&wake));
  assert!(call.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());

  scheduler.run(0);

  assert_eq!(*wake.open_when_woken.lock(), Some(true), "the timeout was counted before the waker ran");
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "the waker's panic does not stop the timeout listeners");
  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the callbacks of a timed call run on `parasitic`");
  match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
}

#[test]
fn a_timeout_listener_that_panics_leaves_the_next_call_timer_to_run() {
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(timed(5));
  breaker.on_call_timeout(|_| -> Result<(), ActorError> { panic!("the timeout listener fails") });
  let mut first = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  let mut second = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  let wakes = [sync::Arc::new(CountingWaker(AtomicUsize::new(0))), sync::Arc::new(CountingWaker(AtomicUsize::new(0)))];
  let wakers = wakes.each_ref().map(|wake| Waker::from(sync::Arc::clone(wake)));
  assert!(first.as_mut().poll(&mut Context::from_waker(&wakers[0])).is_pending());
  assert!(second.as_mut().poll(&mut Context::from_waker(&wakers[1])).is_pending());

  scheduler.run(0);
  scheduler.run(1);

  for wake in &wakes {
    assert_eq!(wake.0.load(Ordering::SeqCst), 1, "each timer wakes its call although its listener panics");
  }
  let mut context = Context::from_waker(Waker::noop());

  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the callbacks of a timed call run on `parasitic`");
  assert_eq!(breaker.current_failure_count(), 2, "both timeouts were counted");
  for call in [first.as_mut(), second.as_mut()] {
    match call.poll(&mut context) {
      | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
      | other => panic!("expected the call timeout, got {other:?}"),
    }
  }
}

#[test]
fn a_failure_listener_that_panics_leaves_the_body_outcome_to_the_caller() {
  for (settings, reports) in [(untimed(5), 3), (timed(5), 0)] {
    let (Fixture { breaker, .. }, executor) = reporting_fixture(settings);
    breaker.on_call_failure(|_| -> Result<(), ActorError> { panic!("the failure listener fails") });
    breaker.on_call_success(|_| -> Result<(), ActorError> { panic!("the success listener fails") });

    assert_eq!(breaker.call_with_sync_circuit_breaker(|| Err::<u8, u8>(7)), Err(CircuitBreakerError::Failed(7)));
    assert_eq!(breaker.call_with_sync_circuit_breaker(|| Ok::<u8, u8>(1)), Ok(1));
    let mut call = pin!(breaker.call_with_circuit_breaker(|| Ok(async { Err::<u8, u8>(8) })));
    match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(Err(CircuitBreakerError::Failed(8))) => {},
      | other => panic!("expected the body's failure, got {other:?}"),
    }
    let text = "only the callbacks of an untimed call run on the breaker's executor";
    assert_eq!(executor.reports.load(Ordering::SeqCst), reports, "{text}");
  }
}

/// Queues its tasks, and its log handler panics.
#[derive(Default)]
struct BrokenLog {
  tasks: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
}

impl TaskExecutor for BrokenLog {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.tasks.lock().push(task);
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    panic!("the log handler fails");
  }
}

/// The callback that settles a call is a task of the breaker's executor in Pekko
/// (`CircuitBreaker.scala:814-823`), so a throw of the log handler ends one.
#[test]
fn a_log_handler_that_panics_at_a_settlement_fails_a_task_of_the_executor() {
  let executor = Arc::new(BrokenLog::default());
  let scheduler = Arc::new(RecordingScheduler::default());
  scheduler.refuse();
  let breaker = CircuitBreaker::new(
    scheduler,
    Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    untimed(1),
    Arc::new(ManualClock::default()),
  );

  assert_eq!(breaker.call_with_sync_circuit_breaker(|| Err::<(), _>(7)), Err(CircuitBreakerError::Failed(7)));

  let tasks = mem::take(&mut *executor.tasks.lock());
  let [task] = <[_; 1]>::try_from(tasks).unwrap_or_else(|tasks| panic!("{} tasks, not one", tasks.len()));
  let failure = catch_unwind(AssertUnwindSafe(task)).expect_err("the task fails");
  assert_eq!(failure.downcast_ref::<&str>(), Some(&"the log handler fails"));
}

#[test]
fn a_panic_whose_value_panics_on_drop_still_lets_the_timer_notify_the_timeout() {
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(timed(1));
  let timeouts = count_timeouts(&breaker);
  let mut call = pin!(breaker.call_with_circuit_breaker_defining_failure(
    || Ok(pending::<Result<(), ()>>()),
    |_: &Result<(), CircuitBreakerError<()>>| -> bool { panic_any(PanicsOnDrop) },
  ));
  assert!(call.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());

  scheduler.run(0);

  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the callbacks of a timed call run on `parasitic`");
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "the drop of the panic does not stop the timer");
}

#[test]
fn a_dropped_call_lets_go_of_its_waker_and_still_times_out() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let timeouts = count_timeouts(&breaker);
  let wake = sync::Arc::new(PanicsOnWake::default());
  let waker = Waker::from(sync::Arc::clone(&wake));
  let mut call = Box::pin(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  assert!(call.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
  drop(waker);
  assert_eq!(sync::Arc::strong_count(&wake), 2, "the call keeps the waker for its timer");

  drop(call);

  assert_eq!(sync::Arc::strong_count(&wake), 1, "the dropped call let go of the waker");
  scheduler.run(0);
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "the call timer still counts the dropped call");
  assert!(breaker.is_open());
}

/// Counts its drop, so a test sees when the breaker drops the listener holding it.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// Registers a half-open listener holding `hold`, and returns how many times
/// the listener was dropped.
fn listener_holding<H: Send + Sync + 'static>(breaker: &CircuitBreaker, hold: H) -> Arc<AtomicUsize> {
  let drops = Arc::new(AtomicUsize::new(0));
  let counter = DropCounter(Arc::clone(&drops));
  breaker.on_half_open(move || {
    let _held = (&hold, &counter);
  });
  drops
}

#[test]
fn a_listener_holding_a_weak_handle_lets_the_breaker_go() {
  let Fixture { breaker, .. } = fixture(untimed(1));
  let weak = breaker.downgrade();
  let drops = listener_holding(&breaker, breaker.downgrade());

  drop(breaker);

  assert_eq!(drops.load(Ordering::SeqCst), 1, "dropping the last clone drops the breaker and its listeners");
  assert!(weak.upgrade().is_none(), "no clone is left to upgrade to");
}

#[test]
fn a_listener_holding_a_strong_clone_keeps_the_breaker_alive() {
  let Fixture { breaker, .. } = fixture(untimed(1));
  let weak = breaker.downgrade();
  let drops = listener_holding(&breaker, breaker.clone());

  drop(breaker);

  assert_eq!(drops.load(Ordering::SeqCst), 0, "the listener's clone keeps the breaker and itself alive");
  assert!(weak.upgrade().is_some(), "the cycle is never freed");
}

#[test]
fn a_listener_calls_back_into_the_breaker_through_its_weak_handle() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  let weak = breaker.downgrade();
  let probes = Arc::new(AtomicUsize::new(0));
  breaker.on_half_open({
    let probes = Arc::clone(&probes);
    move || {
      let breaker = weak.upgrade().expect("the breaker is alive while it notifies");
      assert_eq!(breaker.call_with_sync_circuit_breaker(|| Ok::<_, ()>(7)), Ok(7), "the listener's call is the probe");
      probes.fetch_add(1, Ordering::SeqCst);
    }
  });

  breaker.fail().unwrap();
  scheduler.run(0);

  assert_eq!(probes.load(Ordering::SeqCst), 1);
  assert!(breaker.is_closed(), "the probe made through the weak handle closed the breaker");
}

/// Counts how many times the call woke the task polling it.
struct CountingWaker(AtomicUsize);

impl task::Wake for CountingWaker {
  fn wake(self: sync::Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &sync::Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_call_timer_wakes_the_task_waiting_on_its_call() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let wakes = sync::Arc::new(CountingWaker(AtomicUsize::new(0)));
  let waker = Waker::from(sync::Arc::clone(&wakes));
  let mut context = Context::from_waker(&waker);
  let mut call = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run(0);

  assert_eq!(wakes.0.load(Ordering::SeqCst), 1, "the timer wakes the waiting task once, outside any poll");
  match call.as_mut().poll(&mut context) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
}

#[test]
fn a_reset_that_runs_while_it_is_scheduled_backs_off_from_the_timeout_it_left() {
  let settings =
    untimed(1).with_max_reset_timeout(Duration::from_secs(60)).with_exponential_backoff_factor(2.0).unwrap();
  let Fixture { scheduler, breaker, .. } = fixture(settings);
  let closes_on_half_open = Arc::new(AtomicBool::new(false));
  breaker.on_half_open({
    let weak = breaker.downgrade();
    let closes_on_half_open = Arc::clone(&closes_on_half_open);
    move || {
      if closes_on_half_open.load(Ordering::SeqCst) {
        weak.upgrade().expect("a live breaker").succeed().unwrap();
      }
    }
  });
  breaker.fail().unwrap();
  scheduler.run(0);
  assert!(breaker.is_half_open());

  closes_on_half_open.store(true, Ordering::SeqCst);
  scheduler.runs_inline.store(true, Ordering::SeqCst);
  breaker.fail().unwrap();

  assert_eq!(
    scheduler.delays(),
    [Duration::from_secs(10), Duration::from_secs(20)],
    "the probe's failure reopens for 20s"
  );
  assert!(
    breaker.is_closed(),
    "the 20s reset ran while it was scheduled, and the half-open listener closed the breaker"
  );
  breaker.fail().unwrap();
  assert_eq!(
    scheduler.delays().last(),
    Some(&Duration::from_secs(20)),
    "Pekko reads currentResetTimeout after scheduling: closing returned it to 10s, so the next one is 20s, not 40s"
  );
}

#[test]
fn a_listener_that_panics_while_the_timer_counts_the_call_leaves_the_timer_to_carry_on() {
  let (Fixture { scheduler, breaker, .. }, executor) = reporting_fixture(timed(1));
  breaker.on_open(|| -> Result<(), ActorError> { panic!("the open listener fails") });
  let timeouts = Arc::new(AtomicUsize::new(0));
  breaker.on_call_timeout({
    let timeouts = Arc::clone(&timeouts);
    move |_| {
      timeouts.fetch_add(1, Ordering::SeqCst);
    }
  });
  let mut call = pin!(breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), ()>>())));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run(0);

  assert_eq!(executor.reports.load(Ordering::SeqCst), 0, "the callbacks of a timed call run on `parasitic`");
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "the timer still notifies the timeout");
  assert!(breaker.is_open(), "the transition made before the panic stays made");
  assert_eq!(breaker.current_failure_count(), 1, "the call is counted once");
}

/// A clock that holds up a thread reading it before the breaker opens: the
/// read returns, then `stall` passes before the reader goes on, as a thread
/// preempted between reading the clock and taking the breaker's lock. A read
/// made once the breaker is open returns at once.
#[derive(Default)]
struct StallingClock {
  now: ManualClock,
  stall: AtomicU64,
  breaker: Mutex<Option<WeakCircuitBreaker>>,
}

impl Clock for StallingClock {
  fn monotonic(&self) -> Duration {
    let read = self.now.monotonic();
    let breaker = self.breaker.lock().as_ref().and_then(WeakCircuitBreaker::upgrade);
    if breaker.is_some_and(|breaker| !breaker.is_open()) {
      let stall = Duration::from_nanos(self.stall.swap(0, Ordering::SeqCst));
      self.now.set(read + stall);
    }
    read
  }
}

#[test]
fn an_opening_measures_its_time_left_from_the_time_it_opened() {
  let scheduler = Arc::new(RecordingScheduler::default());
  let clock = Arc::new(StallingClock::default());
  let breaker = CircuitBreaker::new(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::new(InlineTaskExecutor::new()),
    untimed(1),
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  *clock.breaker.lock() = Some(breaker.downgrade());
  clock.stall.store(3_000_000_000, Ordering::SeqCst);

  breaker.fail().unwrap();

  assert_eq!(scheduler.delays(), [Duration::from_secs(10)]);
  assert_eq!(
    remaining_of(&breaker),
    Some(Duration::from_secs(10)),
    "Pekko's Open._enter reads the clock once open, right before it schedules the reset"
  );
}

#[test]
fn a_reopening_inside_the_reset_keeps_its_own_opening_time() {
  let Fixture { scheduler, clock, breaker } = fixture(untimed(1));
  let reopens = Arc::new(AtomicBool::new(true));
  breaker.on_half_open({
    let weak = breaker.downgrade();
    let clock = Arc::clone(&clock);
    let reopens = Arc::clone(&reopens);
    move || {
      if reopens.swap(false, Ordering::SeqCst) {
        clock.set(Duration::from_secs(5));
        weak.upgrade().expect("a live breaker").fail().unwrap();
        clock.set(Duration::from_secs(8));
      }
    }
  });
  scheduler.runs_inline.store(true, Ordering::SeqCst);

  breaker.fail().unwrap();

  assert!(breaker.is_open(), "the reset ran while it was scheduled, and the half-open listener reopened the breaker");
  assert_eq!(scheduler.delays(), [Duration::from_secs(10), Duration::from_secs(10)]);
  assert_eq!(
    remaining_of(&breaker),
    Some(Duration::from_secs(7)),
    "the first opening leaves the time the second one opened at, 5s, alone"
  );
}

/// The refusal of a listener leaves `fail()` (`CircuitBreaker.scala:897-899`), and nobody reports it:
/// any report would panic here.
#[test]
fn a_refused_listener_reaches_the_one_that_fails_the_breaker_without_a_report() {
  let executor = Arc::new(FailingReports::refusing());
  let breaker = CircuitBreaker::new(
    Arc::new(RecordingScheduler::default()),
    Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    untimed(1),
    Arc::new(ManualClock::default()),
  );
  let opened = counting(&breaker);
  assert!(matches!(breaker.fail(), Err(CircuitBreakerRefusal::Listener(_))));
  assert!(breaker.is_open());
  assert_eq!((executor.submissions(), opened.load(Ordering::SeqCst)), (1, 0));
}
