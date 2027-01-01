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

//! Errors that the callbacks of a real circuit breaker return, whose `Display` and `Drop` may
//! panic (#4148), and a host that catches panics and keeps what is written to the standard error.

use std::any::Any;
use std::cell::RefCell;
use std::future::{pending, Future};
use std::mem;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings, error::CircuitBreakerError, CircuitBreaker,
};
use fraktor_actor_port::{define_execution_host, Clock, ExecutionFailure, ExecutionHost, PanicPayload};
use serde::Deserialize;

pub const TEXT: &str = "the text of the error";
pub const TEXT_PANIC: &str = "the text of the error panics (expected)";
pub const DROP_PANIC: &str = "the drop of the error panics (expected)";

const CALL_TIMEOUT: Duration = Duration::from_secs(1);
const RESET_TIMEOUT: Duration = Duration::from_secs(10);

thread_local! {
  static STANDARD_ERROR: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// A host that catches panics, as the one of the standard library does.
struct CatchingHost;

impl ExecutionHost for CatchingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0
  }

  fn write_standard_err(&self, line: &str) {
    STANDARD_ERROR.with_borrow_mut(|lines| lines.push(line.to_owned()));
  }
}

define_execution_host!(CatchingHost);

/// The callback of the breaker that returns the error. The names are those of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Site {
  OnOpen,
  OnHalfOpen,
  OnClose,
  OnCallBreakerOpen,
  OnCallSuccess,
  OnCallFailure,
  OnCallTimeout,
  JudgedResult,
  JudgedTimeout,
}

/// What the context of the callback has heard of the error.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Told {
  Nothing,
  /// The error with its text.
  Report,
  /// The panic of its `Display`.
  TextPanic,
  /// The panic of its `Drop`.
  DropPanic,
}

struct NeverCancelled;

impl Cancellable for NeverCancelled {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

/// Keeps every task until the test runs the first one of a delay.
#[derive(Default)]
struct HeldScheduler(Mutex<Vec<(Duration, Arc<dyn SchedulerTask>)>>);

impl HeldScheduler {
  fn run_first(&self, delay: Duration) {
    let task = {
      let mut tasks = self.0.lock().expect("no panic holds the tasks");
      let index = tasks.iter().position(|(held, _)| *held == delay).expect("a task with the delay");
      tasks.remove(index).1
    };
    task.run();
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.lock().expect("no panic holds the tasks").push((delay, task));
    Ok(Arc::new(NeverCancelled))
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

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

type Task = Box<dyn FnOnce() + Send>;

/// The executor of the breaker. It queues its tasks, and keeps the text of each failure it hears of.
#[derive(Default)]
struct QueueingExecutor {
  tasks: Mutex<Vec<Task>>,
  heard: Mutex<Vec<String>>,
}

impl QueueingExecutor {
  /// Runs each task as an invocation does that lets go of the panic of its report.
  fn run_all(&self) {
    let tasks = mem::take(&mut *self.tasks.lock().expect("no panic holds the tasks"));
    for task in tasks {
      let executor = InlineTaskExecutor::new();
      let run = catch_unwind(AssertUnwindSafe(|| executor.execute(task).expect("an inline executor takes every task")));
      if let Err(payload) = run {
        self.hear(panic_text(payload.as_ref()));
      }
    }
  }

  fn hear(&self, text: &str) {
    self.heard.lock().expect("no panic holds the texts").push(text.to_owned());
  }
}

impl TaskExecutor for QueueingExecutor {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.tasks.lock().expect("no panic holds the tasks").push(task);
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    _cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.hear(message.expect("the error has a text"));
    drop_quietly(cause);
  }
}

fn panic_text(payload: &(dyn Any + Send)) -> &str {
  payload.downcast_ref::<String>().expect("the error panics with a text")
}

/// Drops `value`, and lets nobody hear of its panic.
pub fn drop_quietly<T>(value: T) {
  drop(catch_unwind(AssertUnwindSafe(|| drop(value))));
}

/// One breaker with an error that its callback at `site` returns once.
struct Scene {
  scheduler: Arc<HeldScheduler>,
  executor: Arc<QueueingExecutor>,
  breaker: CircuitBreaker,
  error: Arc<Mutex<Option<ActorError>>>,
  /// How many callbacks have run that come after the one with the error.
  later: Arc<AtomicUsize>,
}

impl Scene {
  fn new(error: ActorError) -> Self {
    let scheduler = Arc::new(HeldScheduler::default());
    let executor = Arc::new(QueueingExecutor::default());
    let breaker = CircuitBreaker::new(
      Arc::clone(&scheduler) as Arc<dyn Scheduler>,
      Arc::clone(&executor) as Arc<dyn TaskExecutor>,
      CircuitBreakerSettings::new(1, CALL_TIMEOUT, RESET_TIMEOUT),
      Arc::new(StoppedClock),
    );
    Self { scheduler, executor, breaker, error: Arc::new(Mutex::new(Some(error))), later: Arc::default() }
  }

  /// The callback that returns the error.
  fn failing<R>(&self) -> impl Fn() -> Result<R, ActorError> + Send + Sync + 'static {
    let error = Arc::clone(&self.error);
    move || Err(error.lock().expect("no panic holds the error").take().expect("the callback runs once"))
  }

  /// A callback that comes after the one with the error.
  fn later(&self) -> impl Fn() + Send + Sync + 'static {
    let later = Arc::clone(&self.later);
    move || {
      later.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn run(&self, site: Site) {
    match site {
      | Site::OnOpen => {
        self.breaker.on_open(self.failing()).on_open(self.later());
        self.open();
      },
      | Site::OnHalfOpen => {
        self.breaker.on_half_open(self.failing()).on_half_open(self.later());
        self.half_open();
      },
      | Site::OnClose => {
        self.breaker.on_close(self.failing()).on_close(self.later());
        self.half_open();
        self.breaker.succeed().expect("the executor takes the listeners");
      },
      | Site::OnCallBreakerOpen => {
        self.breaker.on_call_breaker_open(self.failing()).on_call_breaker_open(self.later());
        self.open();
        let refused = self.breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(()));
        assert!(refused.is_err_and(|error| error.as_open().is_some()));
      },
      | Site::OnCallSuccess => {
        let (failing, later) = (self.failing(), self.later());
        self.breaker.on_call_success(move |_| failing()).on_call_success(move |_| later());
        assert_eq!(self.breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(1)), Ok(1));
      },
      | Site::OnCallFailure => {
        let (failing, later) = (self.failing(), self.later());
        self.breaker.on_call_failure(move |_| failing()).on_call_failure(move |_| later());
        let failed = self.breaker.call_with_sync_circuit_breaker(|| Err::<(), _>(7));
        assert_eq!(failed, Err(CircuitBreakerError::Failed(7)));
      },
      | Site::OnCallTimeout => {
        let (failing, later) = (self.failing(), self.later());
        self.breaker.on_call_timeout(move |_| failing()).on_call_timeout(move |_| later());
        self.time_out(|_| Ok(true));
      },
      | Site::JudgedResult => {
        let (failing, later) = (self.failing(), self.later());
        self.breaker.on_call_failure(move |_| later());
        let failed =
          self.breaker.call_with_sync_circuit_breaker_defining_failure(|| Err::<(), _>(7), move |_| failing());
        assert_eq!(failed, Err(CircuitBreakerError::Failed(7)));
        assert!(self.breaker.is_closed(), "a judgment that fails counts neither way");
      },
      | Site::JudgedTimeout => {
        let (failing, later) = (self.failing(), self.later());
        self.breaker.on_call_timeout(move |_| later());
        self.time_out(move |_| failing());
        assert!(self.breaker.is_closed(), "a judgment that fails counts neither way");
      },
    }
    self.executor.run_all();
  }

  fn open(&self) {
    self.breaker.fail().expect("the executor takes the listeners");
    assert!(self.breaker.is_open());
  }

  fn half_open(&self) {
    self.open();
    self.scheduler.run_first(RESET_TIMEOUT);
    assert!(self.breaker.is_half_open());
  }

  /// Makes a call that comes to no end before its timeout.
  fn time_out(
    &self,
    judge: impl Fn(&Result<(), CircuitBreakerError<u8>>) -> Result<bool, ActorError> + Send + Sync + 'static,
  ) {
    let body = || Ok(pending::<Result<(), u8>>());
    let mut call = pin!(self.breaker.call_with_circuit_breaker_defining_failure(body, judge));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    self.scheduler.run_first(CALL_TIMEOUT);
    assert!(matches!(call.as_mut().poll(&mut context), Poll::Ready(Err(error)) if error.is_timeout()));
  }

  /// What has come to the executor of the breaker, or to the standard error from the context that
  /// judges a call.
  fn told(&self) -> Told {
    let mut heard = mem::take(&mut *self.executor.heard.lock().expect("no panic holds the texts"));
    heard.extend(STANDARD_ERROR.take());
    match heard.as_slice() {
      | [] => Told::Nothing,
      | [text] if text.ends_with(TEXT) => Told::Report,
      | [text] if text.ends_with(TEXT_PANIC) => Told::TextPanic,
      | [text] if text.ends_with(DROP_PANIC) => Told::DropPanic,
      | other => panic!("the context hears of one error once, not {other:?}"),
    }
  }
}

/// What the surroundings of the callback have seen of its error.
pub struct Heard {
  pub told: Told,
  /// The callback that comes behind has run.
  pub goes_on: bool,
  /// How many panics have reached the caller of the breaker or its timer.
  pub caller_panics: usize,
}

/// Lets the callback at `site` of a new breaker return `error`, which the breaker then owns.
pub fn return_error(site: Site, error: ActorError) -> Heard {
  STANDARD_ERROR.take();
  let scene = Scene::new(error);
  let outcome = catch_unwind(AssertUnwindSafe(|| scene.run(site)));
  Heard {
    told: scene.told(),
    goes_on: scene.later.load(Ordering::SeqCst) == 1,
    caller_panics: usize::from(outcome.is_err()),
  }
}
