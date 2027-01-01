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

//! Replays the runs of `crates/actor/kernel/specs/interface/circuit_breaker_contract.qnt`
//! (#1775) against the public `CircuitBreaker`: each action of a run is taken
//! on a real breaker whose timers run on a stepped scheduler, and the breaker
//! observed after it is compared with the model's state. Every observed value
//! is read from the breaker, its scheduler, its executor, its listeners, the
//! failure judgment it calls and the outcomes its calls return. The
//! transition listeners run inline and read the breaker back, so each
//! transition is also a re-entry into the breaker after it released its lock;
//! a success listener may also fail the breaker inline, and a failure
//! listener succeed it. The breaker's clock can hold up the thread that
//! reads it before the breaker opens, as a thread preempted between reading
//! the clock and taking the breaker's lock. The spec's bug modes
//! are the negative controls: the replay rejects each of their runs at the
//! step where their state first differs, on the field that differs.

mod support {
  mod stepped_scheduler;
  mod stepped_scheduler_faults;

  pub(super) use stepped_scheduler::SteppedScheduler;
}

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

// Links the std execution host the kernel's locks name their callers with.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings,
  error::{CircuitBreakerError, CircuitBreakerRefusal},
  CircuitBreaker, CircuitBreakerCall,
};
use fraktor_actor_port::{Clock, ExecutionFailure};
use serde::Deserialize;
use support::SteppedScheduler;

const CALL_TIMEOUT: Duration = Duration::from_secs(100);
const RESET_UNIT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Closed,
  Open,
  HalfOpen,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct TransitionNote {
  notified: Phase,
  read_back: Phase,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelCall {
  origin: Phase,
  settles: u32,
  alive: bool,
  timer_armed: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelBreaker {
  phase: Phase,
  failure_count: u32,
  reset_timer_armed: bool,
  scheduled_reset_timeout: u64,
  calls: Vec<ModelCall>,
  opens: usize,
  half_opens: usize,
  closes: usize,
  breaker_open_notes: usize,
  success_notes: usize,
  failure_notes: usize,
  timeout_notes: usize,
  unscheduled_calls: usize,
  reset_refusals: usize,
  backoff_overflow_reports: usize,
  rejected_timeout: u64,
  #[serde(default)]
  reset_notes: Vec<TransitionNote>,
}

/// The part of the model's state the breaker shows through its public API.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  phase: Phase,
  failure_count: u32,
  pending_reset_timers: usize,
  scheduled_reset_timeout: u64,
  calls: Vec<ModelCall>,
  opens: usize,
  half_opens: usize,
  closes: usize,
  breaker_open_notes: usize,
  success_notes: usize,
  failure_notes: usize,
  timeout_notes: usize,
  unscheduled_calls: usize,
  reset_refusals: usize,
  backoff_overflow_reports: usize,
  /// Remaining whole seconds reported by the last refusal.
  rejected_timeout: u64,
  reset_notes: Vec<TransitionNote>,
}

impl From<&ModelBreaker> for Observed {
  fn from(model: &ModelBreaker) -> Self {
    Self {
      phase: model.phase,
      failure_count: model.failure_count,
      pending_reset_timers: usize::from(model.reset_timer_armed),
      scheduled_reset_timeout: model.scheduled_reset_timeout,
      calls: model.calls.clone(),
      opens: model.opens,
      half_opens: model.half_opens,
      closes: model.closes,
      breaker_open_notes: model.breaker_open_notes,
      success_notes: model.success_notes,
      failure_notes: model.failure_notes,
      timeout_notes: model.timeout_notes,
      unscheduled_calls: model.unscheduled_calls,
      reset_refusals: model.reset_refusals,
      backoff_overflow_reports: model.backoff_overflow_reports,
      rejected_timeout: model.rejected_timeout,
      reset_notes: model.reset_notes.clone(),
    }
  }
}

impl Observed {
  /// Names the fields that differ from `other`.
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let fields = [
      ("phase", self.phase != other.phase),
      ("failure_count", self.failure_count != other.failure_count),
      ("pending_reset_timers", self.pending_reset_timers != other.pending_reset_timers),
      ("scheduled_reset_timeout", self.scheduled_reset_timeout != other.scheduled_reset_timeout),
      ("calls", self.calls != other.calls),
      ("opens", self.opens != other.opens),
      ("half_opens", self.half_opens != other.half_opens),
      ("closes", self.closes != other.closes),
      ("breaker_open_notes", self.breaker_open_notes != other.breaker_open_notes),
      ("success_notes", self.success_notes != other.success_notes),
      ("failure_notes", self.failure_notes != other.failure_notes),
      ("timeout_notes", self.timeout_notes != other.timeout_notes),
      ("unscheduled_calls", self.unscheduled_calls != other.unscheduled_calls),
      ("reset_refusals", self.reset_refusals != other.reset_refusals),
      ("backoff_overflow_reports", self.backoff_overflow_reports != other.backoff_overflow_reports),
      ("rejected_timeout", self.rejected_timeout != other.rejected_timeout),
      ("reset_notes", self.reset_notes != other.reset_notes),
    ];
    fields.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  cb: ModelBreaker,
}

#[derive(Default)]
struct Notes {
  transitions: Mutex<Vec<TransitionNote>>,
  breaker_open: AtomicUsize,
  success: AtomicUsize,
  failure: AtomicUsize,
  timeout: AtomicUsize,
  reset_refusals: AtomicUsize,
  backoff_overflows: AtomicUsize,
  /// Set for one success notification, whose listener then fails the breaker inline.
  fail_on_success: AtomicBool,
  /// Set for one failure notification, whose listener then succeeds the breaker inline.
  succeed_on_failure: AtomicBool,
  succeed_on_timeout: AtomicBool,
  predicate_reports: AtomicUsize,
}

impl Notes {
  /// Counts what the step told the caller of the breaker instead of its executor.
  fn told(&self, step: Result<(), CircuitBreakerRefusal>) {
    let counter = match step {
      | Ok(()) => return,
      | Err(CircuitBreakerRefusal::ResetTimer(_)) => &self.reset_refusals,
      | Err(CircuitBreakerRefusal::ResetTimeout(_)) => &self.backoff_overflows,
      | Err(refusal) => panic!("the executor takes every listener: {refusal}"),
    };
    counter.fetch_add(1, Ordering::SeqCst);
  }
}

/// The breaker's clock: the scheduler's, which can hold up the next thread
/// that reads it. A read made before the breaker opens returns the time it
/// read, then the stall passes, as a thread preempted between reading the
/// clock and taking the breaker's lock; a read made once the breaker is open
/// returns after the stall passed.
struct StallingClock {
  scheduler: Arc<SteppedScheduler>,
  slot: Arc<Mutex<Option<CircuitBreaker>>>,
  stall: Mutex<Option<Duration>>,
}

impl StallingClock {
  /// Lets a stall that no read took pass now.
  fn settle(&self) {
    let stall = self.stall.lock().unwrap().take();
    if let Some(stall) = stall {
      self.scheduler.stall(stall);
    }
  }
}

impl Clock for StallingClock {
  fn monotonic(&self) -> Duration {
    let stall = self.stall.lock().unwrap().take();
    let Some(stall) = stall else {
      return self.scheduler.monotonic();
    };
    let breaker = self.slot.lock().unwrap().clone();
    if breaker.is_some_and(|breaker| breaker.is_open()) {
      self.scheduler.stall(stall);
      return self.scheduler.monotonic();
    }
    let read = self.scheduler.monotonic();
    self.scheduler.stall(stall);
    read
  }
}

/// Runs the breaker's listeners inline and counts the failures it reports.
struct ReportingExecutor {
  inline: InlineTaskExecutor,
  notes: Arc<Notes>,
}

impl TaskExecutor for ReportingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.inline.execute(task)
  }

  fn report_failure(&self, message: Option<&str>) {
    let counter = match message {
      | Some(text) if text.ends_with("is refused") => &self.notes.reset_refusals,
      | Some(text) if text.contains("back off") => &self.notes.backoff_overflows,
      | Some("timeout predicate") => &self.notes.predicate_reports,
      | other => panic!("an unexpected failure report {other:?}"),
    };
    counter.fetch_add(1, Ordering::SeqCst);
  }
}

type Outcome = Result<(), ()>;

/// How user code fails where the model only says that it fails. Pekko has one
/// form, the exception, and its `materialize` makes no difference between a
/// body that throws and a future that fails (`CircuitBreaker.scala:806-808`),
/// so every run ends in the same states in each form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureForm {
  /// The body's future and the failure judgment return `Err`.
  Returned,
  /// The body's future and the failure judgment panic.
  Panicked,
  /// A body that fails right after its `invoke` returns `Err` instead of a
  /// future. Both steps are then one, and are checked after the second.
  ReturnedAtStart,
  /// Such a body panics instead of returning a future.
  PanickedAtStart,
}

impl FailureForm {
  const ALL: [Self; 4] = [Self::Returned, Self::Panicked, Self::ReturnedAtStart, Self::PanickedAtStart];

  const fn panics(self) -> bool {
    matches!(self, Self::Panicked | Self::PanickedAtStart)
  }

  const fn at_start(self) -> bool {
    matches!(self, Self::ReturnedAtStart | Self::PanickedAtStart)
  }

  /// How the breaker must report a body that fails in this form.
  const fn judged(self) -> Judged {
    if self.panics() {
      Judged::Panicked
    } else {
      Judged::Failed
    }
  }

  fn fail<T, E>(self, text: &'static str, error: E) -> Result<T, E> {
    assert!(!self.panics(), "{text}");
    Err(error)
  }
}
type CallResult = Result<(), CircuitBreakerError<()>>;

/// The kind of outcome a failure judgment received.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Judged {
  Succeeded,
  /// The failure the body returned.
  Failed,
  /// The failure the body raised.
  Panicked,
  TimedOut,
  /// A refusal, which never reaches a failure judgment.
  Refused,
}

impl Judged {
  fn of(result: &CallResult) -> Self {
    match result {
      | Ok(()) => Self::Succeeded,
      | Err(error) if error.is_timeout() => Self::TimedOut,
      | Err(CircuitBreakerError::Failed(())) => Self::Failed,
      | Err(CircuitBreakerError::Panicked(_)) => Self::Panicked,
      | Err(_) => Self::Refused,
    }
  }
}

/// What the body does when the call polls it next.
#[derive(Default)]
struct BodyScript {
  outcome: Option<Outcome>,
  /// The call timer to run inside the poll, before the body returns its outcome.
  race_timer: Option<usize>,
}

struct DriverCall {
  origin: Phase,
  future: Option<Pin<Box<CircuitBreakerCall<(), ()>>>>,
  ended: bool,
  script: Arc<Mutex<BodyScript>>,
  defined: Arc<AtomicBool>,
  panic_on_timeout: Arc<AtomicBool>,
  /// How many times the breaker called the call's failure judgment.
  judged: Arc<AtomicUsize>,
  /// The outcome the failure judgment last received.
  judged_outcome: Arc<Mutex<Option<Judged>>>,
  timer: Option<usize>,
  /// Whether the call returned the body's own outcome (a call without a timer).
  body_returned: bool,
}

impl DriverCall {
  /// Checks the outcome the failure judgment of a timed call last received,
  /// and that a call without a call timer never called it.
  fn judged_as(&self, expected: Judged) -> Result<(), String> {
    if self.timer.is_none() {
      return match self.judged.load(Ordering::SeqCst) {
        | 0 => Ok(()),
        | judged => Err(format!("a call without a call timer called its failure judgment {judged} times")),
      };
    }
    match *self.judged_outcome.lock().unwrap() {
      | Some(judged) if judged == expected => Ok(()),
      | other => Err(format!("the failure judgment received {other:?}, not {expected:?}")),
    }
  }

  /// How many times the call settled, as the breaker shows it: each judgment
  /// of a timed call, or the outcome an untimed call returned.
  fn settles(&self) -> u32 {
    let settles =
      if self.timer.is_some() { self.judged.load(Ordering::SeqCst) } else { usize::from(self.body_returned) };
    u32::try_from(settles).unwrap()
  }
}

struct Driver {
  scheduler: Arc<SteppedScheduler>,
  clock: Arc<StallingClock>,
  breaker: CircuitBreaker,
  /// The breaker as its own listeners reach it; emptied on drop, so the
  /// listeners do not keep their breaker alive.
  slot: Arc<Mutex<Option<CircuitBreaker>>>,
  notes: Arc<Notes>,
  calls: Vec<DriverCall>,
  unscheduled_calls: usize,
  /// Whether the breaker has a call timeout, so an admitted call arms one timer.
  timed: bool,
  rejected_timeout: u64,
  observe_reset_ordering: bool,
  form: FailureForm,
}

impl Drop for Driver {
  fn drop(&mut self) {
    self.slot.lock().unwrap().take();
  }
}

fn phase_of(breaker: &CircuitBreaker) -> Phase {
  match (breaker.is_closed(), breaker.is_open(), breaker.is_half_open()) {
    | (true, false, false) => Phase::Closed,
    | (false, true, false) => Phase::Open,
    | (false, false, true) => Phase::HalfOpen,
    | other => panic!("the breaker is in exactly one state, not {other:?}"),
  }
}

fn poll_once(future: Pin<&mut CircuitBreakerCall<(), ()>>) -> Poll<CallResult> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

fn args(action: &str) -> Vec<&str> {
  let inner = action.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
  inner.split(',').map(str::trim).filter(|arg| !arg.is_empty()).collect()
}

impl Driver {
  fn new(action: &str) -> Self {
    if action == "initGrowingBackoff" {
      let settings = CircuitBreakerSettings::new(1, Duration::ZERO, RESET_UNIT)
        .with_max_reset_timeout(RESET_UNIT * 100_001)
        .with_exponential_backoff_factor(100_000.0)
        .unwrap();
      return Self::with_settings(settings, false, RESET_UNIT * 100_000, false);
    }
    let args = args(action);
    if action.starts_with("initResetOrdering(") {
      let delay = RESET_UNIT * args[0].parse::<u32>().unwrap();
      let settings = CircuitBreakerSettings::new(1, Duration::ZERO, delay).with_max_reset_timeout(RESET_UNIT * 5);
      return Self::with_settings(settings, false, RESET_UNIT * 5, true);
    }
    let max_failures: u32 = args[0].parse().unwrap();
    let call_timeout = if args[1] == "true" { CALL_TIMEOUT } else { Duration::ZERO };
    let refuses_call_timer = args[2] == "true";
    // The scheduler refuses each reset longer than this many reset units.
    let reset_limit = RESET_UNIT * args[3].parse::<u32>().unwrap();
    // 1e10 times the 1 s reset unit is 1e19 ns, finite and beyond Long.MaxValue.
    let factor: f64 = args[4].parse().unwrap();
    let settings = CircuitBreakerSettings::new(max_failures, call_timeout, RESET_UNIT)
      .with_max_reset_timeout(RESET_UNIT * 5)
      .with_exponential_backoff_factor(factor)
      .unwrap();
    Self::with_settings(settings, refuses_call_timer, reset_limit, false)
  }

  fn with_settings(
    settings: CircuitBreakerSettings,
    refuses_call_timer: bool,
    reset_limit: Duration,
    observe_reset_ordering: bool,
  ) -> Self {
    let timed_calls = !settings.call_timeout().is_zero();
    let scheduler = SteppedScheduler::new();
    scheduler.refuse_when(move |delay| if delay == CALL_TIMEOUT { refuses_call_timer } else { delay > reset_limit });
    let notes = Arc::new(Notes::default());
    let executor: Arc<dyn TaskExecutor> =
      Arc::new(ReportingExecutor { inline: InlineTaskExecutor::new(), notes: Arc::clone(&notes) });
    let slot: Arc<Mutex<Option<CircuitBreaker>>> = Arc::default();
    let clock =
      Arc::new(StallingClock { scheduler: Arc::clone(&scheduler), slot: Arc::clone(&slot), stall: Mutex::new(None) });
    let breaker = CircuitBreaker::new(
      Arc::clone(&scheduler) as Arc<dyn Scheduler>,
      executor,
      settings,
      Arc::clone(&clock) as Arc<dyn Clock>,
    );
    *slot.lock().unwrap() = Some(breaker.clone());
    let counter = |pick: fn(&Notes) -> &AtomicUsize| {
      let notes = Arc::clone(&notes);
      move || {
        pick(&notes).fetch_add(1, Ordering::SeqCst);
      }
    };
    let entered = |notified: Phase| {
      let notes = Arc::clone(&notes);
      let slot = Arc::clone(&slot);
      move || {
        let breaker = slot.lock().unwrap().clone().expect("the listener's breaker");
        let read_back = phase_of(&breaker);
        notes.transitions.lock().unwrap().push(TransitionNote { notified, read_back });
        if observe_reset_ordering && notified == Phase::HalfOpen {
          breaker.succeed().unwrap();
        }
      }
    };
    let timeout = {
      let notes = Arc::clone(&notes);
      let weak = breaker.downgrade();
      move |_: Duration| {
        notes.timeout.fetch_add(1, Ordering::SeqCst);
        if notes.succeed_on_timeout.swap(false, Ordering::SeqCst) {
          weak.upgrade().expect("live during notification").succeed().unwrap();
        }
      }
    };
    let failed = {
      let notes = Arc::clone(&notes);
      let slot = Arc::clone(&slot);
      move |_: Duration| {
        notes.failure.fetch_add(1, Ordering::SeqCst);
        if notes.succeed_on_failure.swap(false, Ordering::SeqCst) {
          let breaker = slot.lock().unwrap().clone();
          if let Some(breaker) = breaker {
            breaker.succeed().unwrap();
          }
        }
      }
    };
    let succeeded = {
      let notes = Arc::clone(&notes);
      let slot = Arc::clone(&slot);
      move |_: Duration| {
        notes.success.fetch_add(1, Ordering::SeqCst);
        if notes.fail_on_success.swap(false, Ordering::SeqCst) {
          let breaker = slot.lock().unwrap().clone();
          if let Some(breaker) = breaker {
            breaker.fail().unwrap();
          }
        }
      }
    };
    breaker
      .on_open(entered(Phase::Open))
      .on_half_open(entered(Phase::HalfOpen))
      .on_close(entered(Phase::Closed))
      .on_call_breaker_open(counter(|notes| &notes.breaker_open))
      .on_call_success(succeeded)
      .on_call_failure(failed)
      .on_call_timeout(timeout);
    Self {
      scheduler,
      clock,
      breaker,
      slot,
      notes,
      calls: Vec::new(),
      unscheduled_calls: 0,
      timed: timed_calls,
      rejected_timeout: 0,
      observe_reset_ordering,
      form: FailureForm::Returned,
    }
  }

  fn phase(&self) -> Phase {
    phase_of(&self.breaker)
  }

  fn reset_timers(&self) -> Vec<(usize, Duration)> {
    self.scheduler.scheduled().into_iter().filter(|(_, delay)| *delay != CALL_TIMEOUT).collect()
  }

  /// Makes a call. `failing` is the verdict on a body that fails before it
  /// has a future; `None` runs a body whose future waits.
  fn invoke(&mut self, failing: Option<bool>) -> Result<(), String> {
    let form = self.form;
    let origin = self.phase();
    let script: Arc<Mutex<BodyScript>> = Arc::default();
    let defined = Arc::new(AtomicBool::new(failing.unwrap_or(false)));
    let judged = Arc::new(AtomicUsize::new(0));
    let judged_outcome: Arc<Mutex<Option<Judged>>> = Arc::default();
    let bodies = Arc::new(AtomicUsize::new(0));
    let before = self.scheduler.scheduled().len();
    let body = {
      let script = Arc::clone(&script);
      let scheduler = Arc::clone(&self.scheduler);
      let bodies = Arc::clone(&bodies);
      move || {
        bodies.fetch_add(1, Ordering::SeqCst);
        if failing.is_some() {
          return form.fail("body", ());
        }
        Ok(poll_fn(move |_| {
          let (outcome, race_timer) = {
            let mut script = script.lock().unwrap();
            (script.outcome.take(), script.race_timer.take())
          };
          if let Some(timer) = race_timer {
            scheduler.fire(timer);
          }
          match outcome {
            | Some(Err(())) => Poll::Ready(form.fail("body", ())),
            | Some(Ok(())) => Poll::Ready(Ok(())),
            | None => Poll::Pending,
          }
        }))
      }
    };
    let panic_on_timeout = Arc::new(AtomicBool::new(false));
    let verdict = {
      let panic_on_timeout = Arc::clone(&panic_on_timeout);
      let defined = Arc::clone(&defined);
      let judged = Arc::clone(&judged);
      let judged_outcome = Arc::clone(&judged_outcome);
      move |result: &CallResult| {
        judged.fetch_add(1, Ordering::SeqCst);
        *judged_outcome.lock().unwrap() = Some(Judged::of(result));
        if panic_on_timeout.load(Ordering::SeqCst) {
          return form.fail("timeout predicate", ActorError::message("timeout predicate"));
        }
        Ok(defined.load(Ordering::SeqCst))
      }
    };
    let mut future = Box::pin(self.breaker.call_with_circuit_breaker_defining_failure(body, verdict));
    let polled = poll_once(future.as_mut());
    let new_timers: Vec<usize> = self.scheduler.scheduled()[before..]
      .iter()
      .filter(|(_, delay)| *delay == CALL_TIMEOUT)
      .map(|(id, _)| *id)
      .collect();
    let armed = usize::from(self.timed && (polled.is_pending() || failing.is_some()));
    if new_timers.len() != armed {
      return Err(format!("the call armed {} call timers, not {armed}", new_timers.len()));
    }
    let (future, ended) = match polled {
      | Poll::Ready(Err(CircuitBreakerError::Open(open))) => {
        if bodies.load(Ordering::SeqCst) != 0 {
          return Err(String::from("a call the breaker refused ran its body"));
        }
        let remaining = open.remaining_duration();
        if remaining.subsec_nanos() != 0 {
          return Err(format!("unexpected fractional remaining time {remaining:?}"));
        }
        self.rejected_timeout = remaining.as_secs();
        return Ok(());
      },
      | Poll::Ready(Err(CircuitBreakerError::Unscheduled(_))) => {
        if bodies.load(Ordering::SeqCst) != 0 {
          return Err(String::from("a call whose timer was refused ran its body"));
        }
        self.unscheduled_calls += 1;
        (None, true)
      },
      | Poll::Ready(ref result) if failing.is_some() && Judged::of(result) == form.judged() => (Some(future), true),
      | Poll::Ready(other) => return Err(format!("an admitted call whose body waits ended with {other:?}")),
      | Poll::Pending => (Some(future), false),
    };
    let timer = new_timers.first().copied();
    self.calls.push(DriverCall {
      origin,
      future,
      ended,
      script,
      defined,
      panic_on_timeout,
      judged,
      judged_outcome,
      body_returned: failing.is_some() && timer.is_none(),
      timer,
    });
    Ok(())
  }

  /// Completes the body of call `index` with `outcome` and checks what the
  /// call returns: the body's own outcome, or the timeout of a call whose
  /// timer settled it first.
  fn complete(&mut self, index: usize, outcome: Outcome, defined: bool) -> Result<(), String> {
    if index == self.calls.len() {
      self.invoke(Some(defined))?;
      return self.calls[index].judged_as(self.form.judged());
    }
    let call = &mut self.calls[index];
    call.defined.store(defined, Ordering::SeqCst);
    if call.ended {
      // The call already returned its outcome; a body cannot complete it again.
      return Ok(());
    }
    call.script.lock().unwrap().outcome = Some(outcome);
    let future = call.future.as_mut().ok_or("a live call")?;
    let returned = poll_once(future.as_mut());
    call.ended = true;
    call.body_returned = call.timer.is_none();
    let expected = if outcome.is_ok() { Judged::Succeeded } else { self.form.judged() };
    match returned {
      | Poll::Ready(result) if Judged::of(&result) == expected => call.judged_as(expected),
      | other => Err(format!("call {index} returned {other:?}, not the body's {outcome:?}")),
    }
  }

  /// Runs the call timer of call `index`. A live call races it: the timer
  /// runs inside the poll that completes the body, so the call's own guard
  /// must keep the body from settling the call a second time.
  fn time_out(&mut self, index: usize, defined: bool) -> Result<(), String> {
    let call = &mut self.calls[index];
    call.defined.store(defined, Ordering::SeqCst);
    let timer = call.timer.ok_or("a call with a call timer")?;
    if !self.scheduler.is_pending(timer) {
      return Err(format!("the call timer of call {index} no longer waits"));
    }
    let future = match call.future.as_mut() {
      | Some(future) if !call.ended => future,
      | _ => {
        // Only a dropped call gets here: its timer still settles it.
        self.scheduler.fire(timer);
        return call.judged_as(Judged::TimedOut);
      },
    };
    *call.script.lock().unwrap() = BodyScript { outcome: Some(Ok(())), race_timer: Some(timer) };
    let returned = poll_once(future.as_mut());
    call.ended = true;
    match returned {
      | Poll::Ready(Err(error)) if error.is_timeout() => call.judged_as(Judged::TimedOut),
      | other => Err(format!("call {index} returned {other:?}, not the call timeout")),
    }
  }

  fn apply(&mut self, action: &str) -> Result<(), String> {
    let name = action.split_once('(').map_or(action, |(name, _)| name);
    let args = args(action);
    let outcome = |is_err: &str| if is_err == "true" { Err(()) } else { Ok(()) };
    match name {
      | "invoke" => self.invoke(None),
      | "complete" => self.complete(args[0].parse().unwrap(), outcome(args[1]), args[2] == "true"),
      | "completeReentrant" => {
        self.notes.fail_on_success.store(true, Ordering::SeqCst);
        let completed = self.complete(args[0].parse().unwrap(), Ok(()), args[1] == "true");
        self.notes.fail_on_success.store(false, Ordering::SeqCst);
        completed
      },
      | "completeFailReentrant" => {
        self.notes.succeed_on_failure.store(true, Ordering::SeqCst);
        let completed = self.complete(args[0].parse().unwrap(), Err(()), args[1] == "true");
        self.notes.succeed_on_failure.store(false, Ordering::SeqCst);
        completed
      },
      | "timeoutReentrant" => {
        self.notes.succeed_on_timeout.store(true, Ordering::SeqCst);
        self.time_out(args[0].parse().unwrap(), true)?;
        if self.notes.succeed_on_timeout.load(Ordering::SeqCst) {
          return Err("timeout listener did not reenter".into());
        }
        Ok(())
      },
      | "timeoutPanic" => {
        let index = args[0].parse::<usize>().unwrap();
        self.calls[index].panic_on_timeout.store(true, Ordering::SeqCst);
        let before = self.notes.predicate_reports.load(Ordering::SeqCst);
        self.time_out(index, true)?;
        // The judgment of a timed call runs on `parasitic` (`CircuitBreaker.scala:828-834`).
        if self.notes.predicate_reports.load(Ordering::SeqCst) != before {
          return Err("the executor of the breaker got the panic of the predicate".into());
        }
        Ok(())
      },
      | "timeout" => self.time_out(args[0].parse().unwrap(), args[1] == "true"),
      | "dropCall" => {
        self.calls[args[0].parse::<usize>().unwrap()].future = None;
        Ok(())
      },
      | "resetTimerFires" | "delayedResetWithListener" => {
        let pending: Vec<usize> =
          self.reset_timers().into_iter().map(|(id, _)| id).filter(|id| self.scheduler.is_pending(*id)).collect();
        let [id] = pending[..] else {
          return Err(format!("{} reset timers wait, not one", pending.len()));
        };
        self.scheduler.fire(id);
        Ok(())
      },
      | "manualSucceed" => {
        self.notes.told(self.breaker.succeed());
        Ok(())
      },
      | "manualFail" | "failWithResetListener" => {
        self.notes.told(self.breaker.fail());
        Ok(())
      },
      | "manualFailStalled" => {
        *self.clock.stall.lock().unwrap() = Some(RESET_UNIT * args[0].parse::<u32>().unwrap());
        self.notes.told(self.breaker.fail());
        self.clock.settle();
        Ok(())
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let reset_timers = self.reset_timers();
    let transitions = self.notes.transitions.lock().unwrap();
    let count = |phase| transitions.iter().filter(|note| note.notified == phase).count();
    Observed {
      phase: self.phase(),
      failure_count: self.breaker.current_failure_count(),
      pending_reset_timers: reset_timers.iter().filter(|(id, _)| self.scheduler.is_pending(*id)).count(),
      scheduled_reset_timeout: reset_timers.last().map_or(0, |(_, delay)| delay.as_secs()),
      calls: self
        .calls
        .iter()
        .map(|call| ModelCall {
          origin: call.origin,

          settles: call.settles(),
          alive: call.future.is_some(),
          timer_armed: call.timer.is_some_and(|id| self.scheduler.is_pending(id)),
        })
        .collect(),
      opens: count(Phase::Open),
      half_opens: count(Phase::HalfOpen),
      closes: count(Phase::Closed),
      breaker_open_notes: self.notes.breaker_open.load(Ordering::SeqCst),
      success_notes: self.notes.success.load(Ordering::SeqCst),
      failure_notes: self.notes.failure.load(Ordering::SeqCst),
      timeout_notes: self.notes.timeout.load(Ordering::SeqCst),
      unscheduled_calls: self.unscheduled_calls,
      reset_refusals: self.notes.reset_refusals.load(Ordering::SeqCst),
      backoff_overflow_reports: self.notes.backoff_overflows.load(Ordering::SeqCst),
      rejected_timeout: self.rejected_timeout,
      reset_notes: if self.observe_reset_ordering { transitions.clone() } else { Vec::new() },
    }
  }
}

/// Where a replay first parts from the model: the step, its action, and the
/// fields that differ (none when the breaker failed the action itself).
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  states: Option<Box<(Observed, Observed)>>,
  detail: String,
}

/// Whether the call that `steps[index]` admits fails in the next step, so that
/// a body that fails at its start takes both steps at once.
fn fails_at_start(steps: &[Step], index: usize, calls: usize) -> bool {
  let next = steps.get(index + 1).map_or("", |step| step.action.as_str());
  steps[index].action == "invoke"
    && (next.starts_with(&format!("complete({calls}, true, "))
      || next.starts_with(&format!("completeFailReentrant({calls}, ")))
}

/// Returns how many calls failed at their start, each in one step for two of
/// the run.
fn replay(steps: &[Step], form: FailureForm) -> Result<usize, Divergence> {
  let first = steps.first().expect("a run with steps");
  let mut driver = Driver::new(&first.action);
  driver.form = form;
  let mut failed_at_start = 0;
  for (index, step) in steps.iter().enumerate() {
    let diverged = |fields: Vec<&'static str>, states: Option<Box<(Observed, Observed)>>, detail: String| Divergence {
      step: index,
      action: step.action.clone(),
      fields,
      states,
      detail,
    };
    if form.at_start() && fails_at_start(steps, index, driver.calls.len()) {
      failed_at_start += 1;
      continue;
    }
    if index > 0 {
      driver.apply(&step.action).map_err(|detail| diverged(Vec::new(), None, detail))?;
    }
    if !driver.observe_reset_ordering {
      let transitions = driver.notes.transitions.lock().unwrap();
      if let Some(note) = transitions.iter().find(|note| note.notified != note.read_back) {
        return Err(diverged(Vec::new(), None, format!("a transition listener observed {note:?}")));
      }
    }
    let expected = Observed::from(&step.cb);
    let observed = driver.observe();
    if observed != expected {
      let fields = observed.differing_fields(&expected);
      let detail = format!("model {expected:?}, breaker {observed:?}");
      return Err(diverged(fields, Some(Box::new((expected, observed))), detail));
    }
  }
  Ok(failed_at_start)
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  later_overflow_test: Vec<Step>,
  timeout_listener_test: Vec<Step>,
  panic_holds_probe_test: Vec<Step>,
  expired_open_test: Vec<Step>,
  bug_notifies_timeout_first_test: Vec<Step>,
  trips_at_max_failures_test: Vec<Step>,
  success_resets_count_test: Vec<Step>,
  defined_verdict_test: Vec<Step>,
  zero_call_timeout_ignores_definition_test: Vec<Step>,
  half_open_single_probe_test: Vec<Step>,
  half_open_probe_failure_reopens_test: Vec<Step>,
  call_timeout_counts_failure_test: Vec<Step>,
  stale_closed_failure_while_open_test: Vec<Step>,
  dropped_probe_times_out_test: Vec<Step>,
  stale_probe_closes_later_epoch_test: Vec<Step>,
  backoff_grows_below_max_test: Vec<Step>,
  reentrant_fail_before_success_test: Vec<Step>,
  reentrant_fail_in_closed_test: Vec<Step>,
  refused_call_timer_skips_body_test: Vec<Step>,
  refused_reset_stays_open_test: Vec<Step>,
  later_reset_refused_test: Vec<Step>,
  backoff_overflow_keeps_reset_test: Vec<Step>,
  reentrant_succeed_after_timed_failure_test: Vec<Step>,
  reentrant_succeed_before_untimed_failure_test: Vec<Step>,
  stalled_opening_test: Vec<Step>,
  inline_reset_before_open_notification_test: Vec<Step>,
  delayed_reset_after_open_notification_test: Vec<Step>,
  bug_probe_twice_test: Vec<Step>,
  bug_keep_count_on_close_test: Vec<Step>,
  bug_double_settle_test: Vec<Step>,
  bug_drop_cancels_timer_test: Vec<Step>,
  bug_arms_refused_reset_test: Vec<Step>,
  bug_notifies_quiet_open_test: Vec<Step>,
  bug_notifies_failure_first_test: Vec<Step>,
  bug_stamps_before_transition_test: Vec<Step>,
  bug_notifies_open_before_reset_test: Vec<Step>,
}

fn load(text: &str) -> Traces {
  itf::from_str(text).expect("decode the circuit breaker traces")
}

#[test]
fn circuit_breaker_matches_quint_spec() {
  let traces = load(include_str!("circuit_breaker_traces.json"));
  let runs = [
    ("laterOverflowTest", &traces.later_overflow_test),
    ("timeoutListenerTest", &traces.timeout_listener_test),
    ("panicHoldsProbeTest", &traces.panic_holds_probe_test),
    ("expiredOpenTest", &traces.expired_open_test),
    ("tripsAtMaxFailuresTest", &traces.trips_at_max_failures_test),
    ("successResetsCountTest", &traces.success_resets_count_test),
    ("definedVerdictTest", &traces.defined_verdict_test),
    ("zeroCallTimeoutIgnoresDefinitionTest", &traces.zero_call_timeout_ignores_definition_test),
    ("halfOpenSingleProbeTest", &traces.half_open_single_probe_test),
    ("halfOpenProbeFailureReopensTest", &traces.half_open_probe_failure_reopens_test),
    ("callTimeoutCountsFailureTest", &traces.call_timeout_counts_failure_test),
    ("staleClosedFailureWhileOpenTest", &traces.stale_closed_failure_while_open_test),
    ("droppedProbeTimesOutTest", &traces.dropped_probe_times_out_test),
    ("staleProbeClosesLaterEpochTest", &traces.stale_probe_closes_later_epoch_test),
    ("backoffGrowsBelowMaxTest", &traces.backoff_grows_below_max_test),
    ("reentrantFailBeforeSuccessTest", &traces.reentrant_fail_before_success_test),
    ("reentrantFailInClosedTest", &traces.reentrant_fail_in_closed_test),
    ("refusedCallTimerSkipsBodyTest", &traces.refused_call_timer_skips_body_test),
    ("refusedResetStaysOpenTest", &traces.refused_reset_stays_open_test),
    ("laterResetRefusedTest", &traces.later_reset_refused_test),
    ("backoffOverflowKeepsResetTest", &traces.backoff_overflow_keeps_reset_test),
    ("reentrantSucceedAfterTimedFailureTest", &traces.reentrant_succeed_after_timed_failure_test),
    ("reentrantSucceedBeforeUntimedFailureTest", &traces.reentrant_succeed_before_untimed_failure_test),
    ("stalledOpeningTest", &traces.stalled_opening_test),
    ("inlineResetBeforeOpenNotificationTest", &traces.inline_reset_before_open_notification_test),
    ("delayedResetAfterOpenNotificationTest", &traces.delayed_reset_after_open_notification_test),
  ];
  for form in FailureForm::ALL {
    let mut failed_at_start = 0;
    for (name, steps) in runs {
      assert!(!steps.is_empty(), "{name} has steps");
      failed_at_start += replay(steps, form).unwrap_or_else(|divergence| panic!("{name} ({form:?}): {divergence:?}"));
    }
    assert_eq!(failed_at_start > 0, form.at_start(), "{form:?}: {failed_at_start} calls failed at their start");
  }
}

type Mutant = (&'static str, usize, &'static str, &'static [&'static str], Vec<Step>);

fn assert_first_values(name: &str, model: &Observed, real: &Observed) {
  match name {
    | "probe_twice" => {
      assert_eq!((model.calls.len(), real.calls.len()), (2, 1));
      assert_eq!((model.breaker_open_notes, real.breaker_open_notes), (0, 1));
    },
    | "keep_count_on_close" => assert_eq!((model.failure_count, real.failure_count), (1, 0)),
    | "double_settle" => {
      assert_eq!((model.calls[0].settles, real.calls[0].settles), (2, 1));
      assert_eq!((model.failure_notes, real.failure_notes), (1, 0));
      assert_eq!((model.phase, real.phase), (Phase::Open, Phase::Closed));
      assert_eq!((model.failure_count, real.failure_count), (2, 1));
      assert_eq!((model.pending_reset_timers, real.pending_reset_timers), (1, 0));
      assert_eq!((model.scheduled_reset_timeout, real.scheduled_reset_timeout), (1, 0));
      assert_eq!((model.opens, real.opens), (1, 0));
    },
    | "drop_cancels_timer" => assert_eq!((model.calls[0].timer_armed, real.calls[0].timer_armed), (false, true)),
    | "arms_refused_reset" => assert_eq!((model.pending_reset_timers, real.pending_reset_timers), (1, 0)),
    | "notifies_quiet_open" => assert_eq!((model.opens, real.opens), (1, 0)),
    | "notifies_failure_first" | "notifies_timeout_first" => {
      assert_eq!((model.phase, real.phase), (Phase::Closed, Phase::Open));
      assert_eq!((model.failure_count, real.failure_count), (1, 2));
      assert_eq!((model.pending_reset_timers, real.pending_reset_timers), (0, 1));
      assert_eq!((model.scheduled_reset_timeout, real.scheduled_reset_timeout), (0, 1));
      assert_eq!((model.opens, real.opens), (0, 1));
    },
    | "stamps_before_transition" => assert_eq!((model.rejected_timeout, real.rejected_timeout), (1, 2)),
    | "notifies_open_before_reset" => {
      let note = |notified, read_back| TransitionNote { notified, read_back };
      let half = note(Phase::HalfOpen, Phase::HalfOpen);
      let closed = note(Phase::Closed, Phase::Closed);
      assert_eq!(model.reset_notes, [note(Phase::Open, Phase::Open), half, closed]);
      assert_eq!(real.reset_notes, [half, closed, note(Phase::Open, Phase::Closed)]);
    },
    | other => panic!("missing expected values for {other}"),
  }
}

#[test]
fn circuit_breaker_rejects_broken_mutants() {
  let mutants: [Mutant; 10] = [
    (
      "notifies_timeout_first",
      3,
      "timeoutReentrant(0)",
      &["phase", "failure_count", "pending_reset_timers", "scheduled_reset_timeout", "opens"],
      load(include_str!("circuit_breaker_notifies_timeout_first_traces.json")).bug_notifies_timeout_first_test,
    ),
    (
      "probe_twice",
      4,
      "invoke",
      &["calls", "breaker_open_notes"],
      load(include_str!("circuit_breaker_probe_twice_traces.json")).bug_probe_twice_test,
    ),
    (
      "keep_count_on_close",
      4,
      "complete(0, false, false)",
      &["failure_count"],
      load(include_str!("circuit_breaker_keep_count_on_close_traces.json")).bug_keep_count_on_close_test,
    ),
    (
      "double_settle",
      3,
      "complete(0, true, true)",
      &["phase", "failure_count", "pending_reset_timers", "scheduled_reset_timeout", "calls", "opens", "failure_notes"],
      load(include_str!("circuit_breaker_double_settle_traces.json")).bug_double_settle_test,
    ),
    (
      "drop_cancels_timer",
      4,
      "dropCall(0)",
      &["calls"],
      load(include_str!("circuit_breaker_drop_cancels_timer_traces.json")).bug_drop_cancels_timer_test,
    ),
    (
      "arms_refused_reset",
      1,
      "manualFail",
      &["pending_reset_timers"],
      load(include_str!("circuit_breaker_arms_refused_reset_traces.json")).bug_arms_refused_reset_test,
    ),
    (
      "notifies_quiet_open",
      1,
      "manualFail",
      &["opens"],
      load(include_str!("circuit_breaker_notifies_quiet_open_traces.json")).bug_notifies_quiet_open_test,
    ),
    (
      "notifies_failure_first",
      3,
      "completeFailReentrant(0, true)",
      &["phase", "failure_count", "pending_reset_timers", "scheduled_reset_timeout", "opens"],
      load(include_str!("circuit_breaker_notifies_failure_first_traces.json")).bug_notifies_failure_first_test,
    ),
    (
      "stamps_before_transition",
      2,
      "invoke",
      &["rejected_timeout"],
      load(include_str!("circuit_breaker_stamps_before_transition_traces.json")).bug_stamps_before_transition_test,
    ),
    (
      "notifies_open_before_reset",
      1,
      "failWithResetListener",
      &["reset_notes"],
      load(include_str!("circuit_breaker_notifies_open_before_reset_traces.json")).bug_notifies_open_before_reset_test,
    ),
  ];
  for (name, step, action, fields, steps) in mutants {
    assert!(!steps.is_empty(), "{name} has steps");
    // The call of this mutant fails right after its `invoke`, so the forms that
    // fail at the start reach its broken step too.
    let forms = if name == "notifies_failure_first" { &FailureForm::ALL[..] } else { &[FailureForm::Returned] };
    for form in forms {
      let divergence = replay(&steps, *form).expect_err("the breaker must reject the mutant");
      assert_eq!(
        (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
        (step, action, fields),
        "{name} ({form:?}): {}",
        divergence.detail
      );
      let (model, real) = *divergence.states.expect("the action completed before the mismatch");
      assert_first_values(name, &model, &real);
    }
  }
}
