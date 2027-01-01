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

//! Work of the dispatchers of a system that fails, and listeners of a circuit breaker that
//! its executor does not take (#4056).

use std::any::Any;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::panic::{self, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::affinity_pool::{AffinityPoolConfig, AffinityPoolExecutorFactory};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::config::CircuitBreakerSettings;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::CircuitBreaker;
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

use super::system_log::SystemLog;

const POOL: &str = "pool";
const FORK_JOIN: &str = "fork-join";
const AFFINITY: &str = "affinity";
const PINNED: &str = "pinned";
/// How long a repeating task waits between two rounds.
const PERIOD: Duration = Duration::from_millis(10);
const SOON: Duration = Duration::from_millis(10);
const NEVER: Duration = Duration::from_secs(3600);
const MUTEX: &str = "no thread panics with this lock";

type Task = Box<dyn FnOnce() + Send>;

/// Work that fails on a thread of a dispatcher.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum Work {
  ThreadPoolTask,
  ForkJoinTask,
  PinnedTask,
  AffinityTask,
  RepeatingRound,
  BreakerListener,
}

/// Work that fails in an [`InlineTaskExecutor`], on the thread that hands it over.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum InPlace {
  #[serde(rename = "RoundInPlace")]
  Round,
  #[serde(rename = "ListenerInPlace")]
  Listener,
}

/// Who notifies the listeners of a circuit breaker.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum Notifier {
  #[serde(rename = "ByFail")]
  Fail,
  #[serde(rename = "BySucceed")]
  Succeed,
  #[serde(rename = "ByRefusedCall")]
  RefusedCall,
  #[serde(rename = "ByResetTimer")]
  ResetTimer,
  #[serde(rename = "ByUntimedCall")]
  UntimedCall,
  #[serde(rename = "ByTimedCall")]
  TimedCall,
}

/// What a walk sees of its last action besides the log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Deed {
  pub(crate) is_replaced: bool,
  pub(crate) rounds: usize,
  pub(crate) offered: usize,
  pub(crate) is_told: bool,
}

/// The dispatchers of the walks, each with one thread.
pub(crate) fn dispatchers() -> Dispatchers {
  let (one, throughput) = (NonZeroUsize::MIN, Throughput::new(1));
  Dispatchers::with_defaults()
    .with_executor(POOL, Arc::new(ThreadPoolExecutorFactory::new(one)), throughput)
    .with_executor(FORK_JOIN, Arc::new(ForkJoinExecutorFactory::new(one)), throughput)
    .with_executor(AFFINITY, Arc::new(AffinityPoolExecutorFactory::new(AffinityPoolConfig::new(one))), throughput)
    .with_pinned(PINNED, Arc::new(ThreadPoolExecutorFactory::new(one)))
}

/// Hands each listener to `inner`, until it takes no more of them.
struct Choosy {
  inner: Arc<dyn TaskExecutor>,
  offered: AtomicUsize,
  /// How many tasks it still takes.
  takes: AtomicUsize,
}

impl Choosy {
  fn new(inner: &Arc<dyn TaskExecutor>) -> Arc<Self> {
    Arc::new(Self { inner: Arc::clone(inner), offered: AtomicUsize::new(0), takes: AtomicUsize::new(usize::MAX) })
  }

  /// Counts from here on, and takes `tasks` more tasks.
  fn take_only(&self, tasks: usize) {
    self.offered.store(0, Ordering::SeqCst);
    self.takes.store(tasks, Ordering::SeqCst);
  }

  fn offered(&self) -> usize {
    self.offered.load(Ordering::SeqCst)
  }
}

impl TaskExecutor for Choosy {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.offered.fetch_add(1, Ordering::SeqCst);
    if self.takes.load(Ordering::SeqCst) == 0 {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    self.takes.fetch_sub(1, Ordering::SeqCst);
    self.inner.execute(task)
  }

  fn report_failure(&self, message: Option<&str>) {
    self.inner.report_failure(message);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.inner.report_failure_with_cause(message, cause_type, cause);
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    self.inner.report_task_failure(message, cause_type, cause);
  }
}

fn wait_until(limit: Duration, holds: impl Fn() -> bool) -> bool {
  let deadline = Instant::now() + limit;
  while !holds() {
    if Instant::now() > deadline {
      return false;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  true
}

impl SystemLog {
  fn context(&self, id: &str) -> Arc<dyn TaskExecutor> {
    self.system().dispatcher_execution_context(id).expect("the dispatcher runs tasks")
  }

  /// Runs `tasks` on `context`, one behind the other, between two tasks that say the name of their
  /// thread, and returns both names. All of them are handed over at once, so the pool is never idle.
  fn names_around(&self, context: &Arc<dyn TaskExecutor>, tasks: impl IntoIterator<Item = Task>) -> [String; 2] {
    let (says, names) = mpsc::channel();
    let say = |says: mpsc::Sender<String>| -> Task {
      Box::new(move || says.send(thread::current().name().unwrap_or_default().to_owned()).expect("the test waits"))
    };
    let mut queue = VecDeque::from([say(says.clone())]);
    queue.extend(tasks);
    queue.push_back(say(says));
    queue.into_iter().for_each(|task| context.execute(task).expect("the dispatcher takes the task"));
    [(); 2].map(|()| names.recv_timeout(self.limit()).expect("the pool goes on"))
  }

  /// Waits until the failure of a task of `context`, which has one thread, is in the log. A broken
  /// handler ends the thread, whose uncaught error comes last.
  fn wait_for_the_log(&self, context: &Arc<dyn TaskExecutor>, is_handler_broken: bool) {
    self.names_around(context, []);
    if is_handler_broken {
      // Without an uncaught error, the walk says what is missing.
      wait_until(self.limit() / 5, || self.has_an_uncaught_error());
    }
  }

  /// Lets `work` fail. A broken log handler fails at that.
  pub(crate) fn fail_work(&self, work: Work, is_handler_broken: bool) -> Deed {
    self.break_the_handler(is_handler_broken);
    let deed = match work {
      | Work::ThreadPoolTask => self.fail_a_task(POOL, is_handler_broken),
      // The model does not tell whether the thread of a fork-join pool gets a successor.
      | Work::ForkJoinTask => Deed { is_replaced: false, ..self.fail_a_task(FORK_JOIN, is_handler_broken) },
      | Work::PinnedTask => self.fail_a_task(PINNED, is_handler_broken),
      | Work::AffinityTask => self.fail_a_task(AFFINITY, is_handler_broken),
      | Work::RepeatingRound => self.fail_a_round(is_handler_broken),
      | Work::BreakerListener => self.fail_a_listener(is_handler_broken),
    };
    self.break_the_handler(false);
    deed
  }

  fn fail_a_task(&self, id: &str, is_handler_broken: bool) -> Deed {
    let context = self.context(id);
    let failing: Task = Box::new(|| panic_any("the task failed"));
    let [before, after] = self.names_around(&context, [failing]);
    self.wait_for_the_log(&context, is_handler_broken);
    Deed { is_replaced: before != after, ..Deed::default() }
  }

  fn fail_a_round(&self, is_handler_broken: bool) -> Deed {
    let context = self.context(POOL);
    let rounds = Arc::<AtomicUsize>::default();
    let (runs, ran) = mpsc::channel();
    let (counted, runs) = (Arc::clone(&rounds), Mutex::new(runs));
    let round = FnSchedulerTask::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      runs.lock().expect(MUTEX).send(()).unwrap_or_default();
      panic!("the round failed");
    });
    let scheduler = self.system().scheduler();
    let booked = scheduler.schedule_with_fixed_delay(PERIOD, PERIOD, Arc::new(round), Arc::clone(&context) as _);
    booked.expect("the scheduler is open");
    ran.recv_timeout(self.limit()).expect("the round runs");
    self.wait_for_the_log(&context, is_handler_broken);
    self.wait_past_the_next_round(&context);
    Deed { rounds: rounds.load(Ordering::SeqCst), ..Deed::default() }
  }

  /// Waits for a task that `context`, which has one thread, runs behind a round that the scheduler
  /// has booked by now.
  fn wait_past_the_next_round(&self, context: &Arc<dyn TaskExecutor>) {
    let (runs, ran) = mpsc::channel();
    let runs = Mutex::new(runs);
    let behind = FnSchedulerTask::new(move || runs.lock().expect(MUTEX).send(()).expect("the test waits"));
    let booked = self.system().scheduler().schedule_once(2 * PERIOD, Arc::new(behind), Arc::clone(context) as _);
    booked.expect("the scheduler is open");
    ran.recv_timeout(self.limit()).expect("the scheduler goes on");
  }

  /// Lets `work` fail on the thread of this call.
  pub(crate) fn fail_in_place(&self, work: InPlace) -> Deed {
    match work {
      | InPlace::Round => self.fail_a_round_in_place(),
      | InPlace::Listener => self.fail_a_listener_in_place(),
    }
  }

  /// Schedules a repeating task without a delay before its first round, which fails.
  fn fail_a_round_in_place(&self) -> Deed {
    let rounds = Arc::<AtomicUsize>::default();
    let counted = Arc::clone(&rounds);
    let round = FnSchedulerTask::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      panic!("the round failed");
    });
    let scheduler = self.system().scheduler();
    let booked = panic::catch_unwind(AssertUnwindSafe(|| {
      scheduler.schedule_with_fixed_delay(Duration::ZERO, PERIOD, Arc::new(round), Arc::new(InlineTaskExecutor::new()))
    }));
    self.wait_past_the_next_round(&self.context(POOL));
    let is_told = !matches!(booked, Ok(Ok(_)));
    Deed { rounds: rounds.load(Ordering::SeqCst), is_told, ..Deed::default() }
  }

  /// Has a circuit breaker notify two listeners, of which the first one fails.
  fn fail_a_listener_in_place(&self) -> Deed {
    let here: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let executor = Choosy::new(&here);
    let breaker = self.breaker(&executor, NEVER, NEVER);
    breaker.on_open(|| -> Result<(), ActorError> { panic!("the listener failed") }).on_open(|| {});
    let told = panic::catch_unwind(AssertUnwindSafe(|| breaker.fail()));
    Deed { offered: executor.offered(), is_told: !matches!(told, Ok(Ok(()))), ..Deed::default() }
  }

  fn breaker(&self, executor: &Arc<Choosy>, call_timeout: Duration, reset_timeout: Duration) -> CircuitBreaker {
    CircuitBreaker::new(
      self.system().scheduler(),
      Arc::clone(executor) as Arc<dyn TaskExecutor>,
      CircuitBreakerSettings::new(1, call_timeout, reset_timeout),
      Arc::new(SystemClock::new()),
    )
  }

  fn fail_a_listener(&self, is_handler_broken: bool) -> Deed {
    let context = self.context(POOL);
    let executor = Choosy::new(&context);
    let breaker = self.breaker(&executor, NEVER, NEVER);
    breaker.on_open(|| Err::<(), _>(ActorError::message("the listener failed")));
    let is_told = breaker.fail().is_err();
    self.wait_for_the_log(&context, is_handler_broken);
    Deed { offered: executor.offered(), is_told, ..Deed::default() }
  }

  /// Has `by` notify two listeners of a circuit breaker whose executor takes none of them.
  pub(crate) fn refuse_listener(&self, by: Notifier) -> Deed {
    let context = self.context(POOL);
    let executor = Choosy::new(&context);
    let (call_timeout, reset_timeout) = match by {
      | Notifier::Succeed | Notifier::ResetTimer => (NEVER, SOON),
      | Notifier::UntimedCall => (Duration::ZERO, NEVER),
      | Notifier::Fail | Notifier::RefusedCall | Notifier::TimedCall => (NEVER, NEVER),
    };
    let breaker = self.breaker(&executor, call_timeout, reset_timeout);
    let call = || breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(()));
    let mut reset_tasks = 0;
    let is_told = match by {
      | Notifier::Fail => {
        breaker.on_open(|| {}).on_open(|| {});
        executor.take_only(0);
        let told = breaker.fail();
        assert!(breaker.is_open(), "the breaker opens although nobody hears of it");
        told.is_err()
      },
      | Notifier::Succeed => {
        breaker.fail().expect("nobody listens");
        assert!(wait_until(self.limit(), || breaker.is_half_open()), "the reset timer runs");
        breaker.on_close(|| {}).on_close(|| {});
        executor.take_only(0);
        let told = breaker.succeed();
        assert!(breaker.is_closed(), "the breaker closes although nobody hears of it");
        told.is_err()
      },
      | Notifier::RefusedCall => {
        breaker.on_call_breaker_open(|| {}).on_call_breaker_open(|| {});
        breaker.fail().expect("nobody listens");
        executor.take_only(0);
        call().expect_err("the breaker is open").as_open().is_none()
      },
      | Notifier::ResetTimer => {
        breaker.on_half_open(|| {}).on_half_open(|| {});
        reset_tasks = 1;
        executor.take_only(reset_tasks);
        breaker.fail().expect("nobody listens");
        assert!(wait_until(self.limit(), || breaker.is_half_open()), "the reset timer runs");
        false
      },
      | Notifier::UntimedCall | Notifier::TimedCall => {
        breaker.on_call_success(|_| {}).on_call_success(|_| {});
        executor.take_only(0);
        call().is_err()
      },
    };
    self.wait_for_the_log(&context, false);
    Deed { offered: executor.offered() - reset_tasks, is_told, ..Deed::default() }
  }
}
