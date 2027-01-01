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

//! Replays the runs of `specs/interface/ask_await_contract.qnt` against a real ask with a
//! deadline on the asked system's scheduler that one task awaits through
//! `.await` (#2449, #2475).
//!
//! The asked system's scheduler runs on a manual clock supplied through
//! `ClockSetup` and is wrapped in a counting `SchedulerSetup` so `armed`
//! tracks live uncancelled, unrun reservations on the real
//! `LightArrayRevolverScheduler`. `PassDeadline` moves the clock past the
//! deadline without driving the scheduler, and `RunTimer` drives the asked
//! system so its scheduler ticks and runs the reserved timeout task inline.
//!
//! The task polls the future with one of two counting wakers. The copies of a
//! waker the ask keeps are read from its reference count, and a waker that is
//! woken polls the future again from inside its wake, which finds it ready
//! only if the wake comes after the ask recorded its result and released its
//! lock. The second waker panics after it polls again, as an executor's waker
//! may: a run that wakes it checks that the panic stops neither the ask nor
//! the steps after it.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::ToString;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::{Arc, Weak};

use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::{
  scheduler::TickOutcome, Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::IllegalStateError;
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::actor::Status;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::message::Message;
use crate::kernel::pattern::AskError;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;

use super::super::AskFuture;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/ask_await_contract.qnt";
const SEED: &str = "0x2449";
const RUNS: [&str; 16] = [
  "awaitReplyTest",
  "awaitFailTest",
  "awaitExpiryTest",
  "lookBeforeTimerTest",
  "replyBeforeTimerTest",
  "pollFromAnotherWakerTest",
  "dropWhileWaitingTest",
  "dropThenExpiryTest",
  "replyBeforePollTest",
  "unseenExpiryTest",
  "dropUnseenThenExpiryTest",
  "lateLookTest",
  "lateReplyTest",
  "terminateWhileWaitingTest",
  "terminateThenPollTest",
  "terminateAfterDeadlineBeforeTimerTest",
];
/// The ask's timeout on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);
/// How far `PassDeadline` moves the manual clock past `TIMEOUT` so the wheel
/// ticks past the scheduled slot when `RunTimer` drives the scheduler.
const EXPIRE_ADVANCE: Duration = Duration::from_millis(1200);

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
  fn advance(&self, by: Duration) {
    let nanos = u64::try_from(by.as_nanos()).expect("advance fits in u64 nanos");
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// Wraps a real `LightArrayRevolverScheduler` to count live reservations.
struct TrackedScheduler {
  inner: Arc<LightArrayRevolverScheduler>,
  armed: Arc<AtomicUsize>,
}

struct TrackedTask {
  inner: Arc<dyn SchedulerTask>,
  done: Arc<AtomicBool>,
  armed: Arc<AtomicUsize>,
}

impl TrackedTask {
  fn finish(&self) {
    if !self.done.swap(true, Ordering::SeqCst) {
      self.armed.fetch_sub(1, Ordering::SeqCst);
    }
  }
}

impl SchedulerTask for TrackedTask {
  fn run(&self) {
    self.finish();
    self.inner.run();
  }
}

impl Drop for TrackedTask {
  fn drop(&mut self) {
    self.finish();
  }
}

struct TrackedCancellable {
  inner: Arc<dyn Cancellable>,
  done: Arc<AtomicBool>,
  armed: Arc<AtomicUsize>,
}

impl Cancellable for TrackedCancellable {
  fn cancel(&self) -> bool {
    let cancelled = self.inner.cancel();
    if cancelled && !self.done.swap(true, Ordering::SeqCst) {
      self.armed.fetch_sub(1, Ordering::SeqCst);
    }
    cancelled
  }

  fn is_cancelled(&self) -> bool {
    self.inner.is_cancelled()
  }
}

impl Scheduler for TrackedScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> CoreResult<Arc<dyn Cancellable>, ScheduleError> {
    let done = Arc::new(AtomicBool::new(false));
    let tracked_task: Arc<dyn SchedulerTask> =
      Arc::new(TrackedTask { inner: task, done: Arc::clone(&done), armed: Arc::clone(&self.armed) });
    self.armed.fetch_add(1, Ordering::SeqCst);
    match self.inner.schedule_once(delay, tracked_task, executor) {
      | Ok(cancellable) => {
        Ok(Arc::new(TrackedCancellable { inner: cancellable, done, armed: Arc::clone(&self.armed) }))
      },
      | Err(error) => {
        if !done.swap(true, Ordering::SeqCst) {
          self.armed.fetch_sub(1, Ordering::SeqCst);
        }
        Err(error)
      },
    }
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> CoreResult<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> CoreResult<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    self.inner.max_frequency()
  }

  fn is_ticking_here(&self) -> bool {
    self.inner.is_ticking_here()
  }

  fn close(&self) -> CoreResult<(), SchedulerCloseError> {
    self.inner.close()
  }
}

/// The future the task awaits, until the task drops it.
type HeldFuture = Arc<Mutex<Option<AskFuture>>>;

/// A waker that counts its wakes and, in each, polls the future again. One
/// that `panics` then panics, as an executor's waker may.
struct Probe {
  future: Weak<Mutex<Option<AskFuture>>>,
  wakes: AtomicUsize,
  early_wakes: AtomicUsize,
  panics: bool,
}

impl Probe {
  fn new(future: &HeldFuture, panics: bool) -> Arc<Self> {
    Arc::new(Self {
      future: Arc::downgrade(future),
      wakes: AtomicUsize::new(0),
      early_wakes: AtomicUsize::new(0),
      panics,
    })
  }

  fn poll_again(&self) {
    let Some(future) = self.future.upgrade() else {
      return;
    };
    let Some(mut held) = future.try_lock() else {
      return;
    };
    if let Some(future) = held.as_mut() {
      if Pin::new(future).poll(&mut Context::from_waker(Waker::noop())).is_pending() {
        self.early_wakes.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  /// The copies of this waker that the ask keeps, besides the test's own.
  fn observed(self: &Arc<Self>) -> Observed {
    Observed {
      registered: Arc::strong_count(self) - 1,
      wakes: self.wakes.load(Ordering::SeqCst),
      early_wakes: self.early_wakes.load(Ordering::SeqCst),
    }
  }
}

impl Wake for Probe {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
    self.poll_again();
    assert!(!self.panics, "the second waker panics in its wake");
  }
}

struct NoOpSignal;

impl WakeSignal for NoOpSignal {
  fn wait(&self, _max: Duration) -> bool {
    false
  }

  fn notify(&self) {}
}

struct NoOpSignalFactory;

impl WakeSignalFactory for NoOpSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(NoOpSignal)
  }
}

type TaskQueue = Arc<Mutex<VecDeque<Runnable>>>;

#[derive(Clone, Default)]
struct QueuedDispatcher {
  tasks: TaskQueue,
  holding: Arc<AtomicBool>,
}

impl QueuedDispatcher {
  fn hold(&self) {
    self.holding.store(true, Ordering::SeqCst);
  }

  /// Runs what waits, and each later task on the thread that brings it.
  fn release(&self) {
    self.holding.store(false, Ordering::SeqCst);
    loop {
      let next = self.tasks.lock().pop_front();
      let Some(task) = next else {
        return;
      };
      task.run();
    }
  }
}

struct QueuedExecutor {
  tasks: TaskQueue,
  holding: Arc<AtomicBool>,
}

impl DispatcherExecutor for QueuedExecutor {
  fn execute(&self, task: Runnable) -> CoreResult<(), ExecutionFailure> {
    if self.holding.load(Ordering::SeqCst) {
      self.tasks.lock().push_back(task);
    } else {
      task.run();
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for QueuedDispatcher {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: self.tasks.clone(), holding: self.holding.clone() })
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: self.tasks.clone(), holding: self.holding.clone() })
  }
}

struct Fixture {
  /// The system of the asked recipient, which `Terminate` ends.
  system: ActorSystem,
  clock: Arc<ManualClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  armed: Arc<AtomicUsize>,
  /// A separate system with a queued dispatcher holding a piped recipient, so
  /// any synchronous timeout delivery during `poll` is observed directly.
  observer: ActorSystem,
  /// The default dispatcher of `observer`.
  dispatcher: QueuedDispatcher,
  piped: bool,
  piped_count: Arc<AtomicUsize>,
  observer_deliveries: usize,
  replier: Arc<Mutex<Option<ActorRef>>>,
  responder: ActorRef,
  future: HeldFuture,
  first: Arc<Probe>,
  second: Arc<Probe>,
  ready: Outcome,
}

impl Drop for Fixture {
  fn drop(&mut self) {
    // The end of the system waits for its default dispatcher.
    self.dispatcher.release();
    drop(self.observer.terminate_and_run());
  }
}

impl Fixture {
  fn start() -> Self {
    let clock = Arc::new(ManualClock::default());
    let armed = Arc::new(AtomicUsize::new(0));
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock.clone() as Arc<dyn Clock>));
    let tracked = Arc::new(TrackedScheduler { inner: Arc::clone(&scheduler), armed: Arc::clone(&armed) });
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>))
      .with_setup(SchedulerSetup::new(move |_, _, _| tracked.clone() as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("AskAwaitMBT", Arc::new(ChannelBoundary::new()), setup);
    let dispatcher = QueuedDispatcher::default();
    let dispatchers = Dispatchers::with_defaults().with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(dispatcher.clone()),
      Throughput::new(5),
    );
    let observer_setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
      .with_setup(dispatchers);
    let observer = ActorSystem::with_setup("AskAwaitMBTObserver", Arc::new(ChannelBoundary::new()), observer_setup);
    dispatcher.hold();
    let replier = Arc::new(Mutex::new(None));
    let captured = replier.clone();
    let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| {
      *captured.lock() = sender.cloned();
    });
    let ask_future = responder.ask_with_timeout("question", Timeout::new(TIMEOUT));
    let piped_count = Arc::new(AtomicUsize::new(0));
    let future = Arc::new(Mutex::new(Some(ask_future)));
    system.run_until_idle();
    // The wheel takes the reservation in once it has caught up with the clock
    // (`LightArrayRevolverScheduler.scala:331-369`). A reservation that the clock
    // overtakes in the queue counts from the later time.
    while scheduler.next_tick() == TickOutcome::Advanced {}
    let first = Probe::new(&future, false);
    let second = Probe::new(&future, true);
    Self {
      system,
      clock,
      scheduler,
      armed,
      observer,
      dispatcher,
      piped: false,
      piped_count,
      observer_deliveries: 0,
      replier,
      responder,
      future,
      first,
      second,
      ready: Outcome::Pending,
    }
  }

  fn poll(&mut self, second: bool) -> Result {
    let probe = if second { &self.second } else { &self.first };
    let waker = Waker::from(Arc::clone(probe));
    let before = self.piped_count.load(Ordering::SeqCst);
    let mut held = self.future.lock();
    let future = held.as_mut().ok_or_else(|| IllegalStateError::new("the future was dropped".into()))?;
    let poll = Pin::new(&mut *future).poll(&mut Context::from_waker(&waker));
    if poll.is_pending() && !self.piped {
      let recorded = Arc::clone(&self.piped_count);
      let recipient = self.observer.function_ref("piped", move |_: Option<&ActorRef>, _: Message| {
        recorded.fetch_add(1, Ordering::SeqCst);
      });
      future.pipe_to(recipient);
      self.piped = true;
    }
    drop(held);
    drop(waker);
    let after = self.piped_count.load(Ordering::SeqCst);
    self.observer_deliveries += after.saturating_sub(before);
    self.ready = match poll {
      | Poll::Pending => Outcome::Pending,
      | Poll::Ready(Ok(reply)) if reply.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | Poll::Ready(Err(AskError::Failed(_))) => Outcome::Failed,
      | Poll::Ready(Err(AskError::AskTimedOut(_))) => Outcome::TimedOut,
      | Poll::Ready(other) => {
        return Err(IllegalStateError::new(format!("unexpected await result {other:?}")).into());
      },
    };
    Ok(())
  }

  fn answer(&self, message: Message) -> Result {
    let replier = self.replier.lock().clone();
    let replier = replier.ok_or_else(|| IllegalStateError::new("the question has no sender".into()))?;
    replier.tell(message, self.responder.clone());
    Ok(())
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "PollFirst" => self.poll(false)?,
      | "PollSecond" => self.poll(true)?,
      | "Reply" => self.answer(Message::new("reply"))?,
      | "Fail" => self.answer(Message::new(Status::failure(IllegalStateError::new("failed".into()))))?,
      | "PassDeadline" => self.clock.advance(EXPIRE_ADVANCE),
      | "RunTimer" => {
        if !self.system.is_terminated() {
          while self.scheduler.next_tick() == TickOutcome::Advanced {}
        }
      },
      | "Terminate" => drop(self.system.terminate()),
      | "DropFuture" => {
        let dropped = self.future.lock().take();
        drop(dropped);
      },
      | other => return Err(IllegalStateError::new(format!("unexpected ask action {other}")).into()),
    }
    if !matches!(action, "PassDeadline" | "PollFirst" | "PollSecond") && !self.system.is_terminated() {
      self.system.run_until_idle();
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  Failed,
  TimedOut,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  registered: usize,
  wakes: usize,
  early_wakes: usize,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct AwaitState {
  ready: Outcome,
  armed: usize,
  first: Observed,
  second: Observed,
  dropped: bool,
  system_terminated: bool,
  observer_deliveries: usize,
}

#[derive(Default)]
struct AwaitDriver(Option<Fixture>);

impl ReplayDriver for AwaitDriver {
  type State = AwaitState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Start" {
      self.0 = Some(Fixture::start());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateError::new("trace has not started".into()))?.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AwaitDriver {
  type State = AwaitState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AwaitDriver> for AwaitState {
  fn from_driver(driver: &AwaitDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateError::new("trace has not started".into()))?;
    Ok(Self {
      ready: fixture.ready,
      armed: fixture.armed.load(Ordering::SeqCst),
      first: fixture.first.observed(),
      second: fixture.second.observed(),
      dropped: fixture.future.lock().is_none(),
      system_terminated: fixture.system.is_terminated(),
      observer_deliveries: fixture.observer_deliveries,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_awaited_ask_follows_each_run_of_its_model_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, AwaitDriver::default())
    } else {
      run_test(AwaitDriver::default(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real awaited ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant breaks one rule of the model, and the real
// awaited ask rejects the run it changes, at the first state that differs and
// on what the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_awaited_ask_rejects_each_mutant_of_its_model() {
  let wakes: fn(&AwaitState, &AwaitState) -> bool = |model, rust| {
    (model.first.wakes, model.second.wakes, model.first.registered, model.second.registered)
      != (rust.first.wakes, rust.second.wakes, rust.first.registered, rust.second.registered)
  };
  let registered: fn(&AwaitState, &AwaitState) -> bool =
    |model, rust| (model.first.registered, model.second.registered) != (rust.first.registered, rust.second.registered);
  let early_wakes: fn(&AwaitState, &AwaitState) -> bool = |model, rust| {
    (model.first.early_wakes, model.second.early_wakes) != (rust.first.early_wakes, rust.second.early_wakes)
  };
  let armed: fn(&AwaitState, &AwaitState) -> bool = |model, rust| model.armed != rust.armed;
  let ready: fn(&AwaitState, &AwaitState) -> bool = |model, rust| model.ready != rust.ready;
  let mutants: [RunMutant<'_, AwaitState>; 10] = [
    // The ask settles without waking the task that waits, which keeps its waker.
    RunMutant {
      name: "settle-keeps-waker",
      from: "(probes({ ...r, armed: 0 }, woken._1, woken._2), woken._1, result)",
      to: "(probes({ ...r, armed: 0 }, a, NoWaker), a, result)",
      run: "awaitReplyTest",
      at: "Reply",
      differs: wakes,
    },
    // A poll from another waker leaves the first one kept.
    RunMutant {
      name: "poll-keeps-old-waker",
      from: "| Waiting(replaced) => (Waiting(waker), PendingStep(replaced))",
      to: "| Waiting(replaced) => (Waiting(replaced), PendingStep(NoWaker))",
      run: "pollFromAnotherWakerTest",
      at: "PollSecond",
      differs: registered,
    },
    // Dropping the future leaves its waker kept.
    RunMutant {
      name: "drop-keeps-waker",
      from: "| Waiting(waker) => (Idle, waker)",
      to: "| Waiting(waker) => (Waiting(waker), NoWaker)",
      run: "dropWhileWaitingTest",
      at: "DropFuture",
      differs: registered,
    },
    // #2408: the start of the ask reserves no deadline, which only a look
    // would.
    RunMutant {
      name: "start-reserves-nothing",
      from: "ready: Pending,\n      armed: 1,",
      to: "ready: Pending,\n      armed: 0,",
      run: "unseenExpiryTest",
      at: "Start",
      differs: armed,
    },
    // An ask that settles forgets to cancel its reservation.
    RunMutant {
      name: "settle-forgets-reservation",
      from: "(probes({ ...r, armed: 0 }, woken._1, woken._2), woken._1, result)",
      to: "(probes(r, woken._1, woken._2), woken._1, result)",
      run: "replyBeforePollTest",
      at: "Reply",
      differs: armed,
    },
    // The waker is woken before the result is readable.
    RunMutant {
      name: "wake-before-result",
      from: "earlyWakes: r.first.earlyWakes,",
      to: "earlyWakes: r.first.earlyWakes + (if (woken == FirstWaker) 1 else 0),",
      run: "awaitReplyTest",
      at: "Reply",
      differs: early_wakes,
    },
    // Pre-#140 behavior: a reply after the deadline clock instant before the
    // scheduler runs is rejected as timed out instead of winning, as Pekko's
    // PromiseActorRef.! allows.
    RunMutant {
      name: "late-reply-times-out",
      from: "else settled(s, awaiter, result),",
      to: "else settled(s, awaiter, if (clockPassed and not(discarded)) TimedOut else result),",
      run: "replyBeforeTimerTest",
      at: "PollFirst",
      differs: ready,
    },
    // #2475: a poll after the clock passed expires the ask before the
    // scheduler runs.
    RunMutant {
      name: "look-expires-ask",
      from: "val after = poll(s, awaiter, outcome, waker)",
      to: "val after = if (clockPassed and not(discarded) and outcome == Pending) { val exp = settled(s, awaiter, TimedOut); ({ ...exp._1, ready: TimedOut }, exp._2, exp._3) } else poll(s, awaiter, outcome, waker)",
      run: "lookBeforeTimerTest",
      at: "PollFirst",
      differs: ready,
    },
    // The termination of the asked recipient's system leaves the deadline armed.
    RunMutant {
      name: "termination-keeps-deadline",
      from: "transition(({ ...ended, armed: 0 }, awaiter, outcome), clockPassed, true, lastWaker, Terminate)",
      to: "transition((ended, awaiter, outcome), clockPassed, discarded, lastWaker, Terminate)",
      run: "terminateWhileWaitingTest",
      at: "Terminate",
      differs: armed,
    },
    // #2475: terminating the system after the clock passed expires the ask
    // instead of closing the scheduler and discarding the pending task.
    RunMutant {
      name: "termination-expires-ask",
      from: "if (outcome == Pending)\n        transition(({ ...ended, armed: 0 }, awaiter, outcome), clockPassed, true, lastWaker, Terminate)",
      to: "if (outcome == Pending and clockPassed)\n        transition(settled(ended, awaiter, TimedOut), clockPassed, discarded, lastWaker, Terminate)\n      else if (outcome == Pending)\n        transition(({ ...ended, armed: 0 }, awaiter, outcome), clockPassed, true, lastWaker, Terminate)",
      run: "terminateAfterDeadlineBeforeTimerTest",
      at: "Terminate",
      differs: wakes,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, AwaitDriver::default);
}
