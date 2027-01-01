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

//! Replays the runs of `specs/graceful_stop.qnt` against a real
//! `graceful_stop` of an actor in a real actor system (#1649).
//!
//! The target is an actor that counts the stop messages it receives and does
//! not stop on them, so that `TargetStops` (a `PoisonPill`), the deadline, and
//! other messages to the temporary watcher come in the order of the run. The
//! system logs its death watch (`DebugSettings::with_lifecycle`), and the
//! target's `now watched by` and `no longer watched by` lines are the Watch
//! that added the temporary watcher and the Unwatch that removed it. Right
//! after `Start`, another reference watches the temporary watcher, so the
//! watcher's `Terminated` shows when the stop settles even after the caller
//! dropped it. The deadline is on the manual ask timer, so
//! `Expire` moves the clock past it and runs the timer's decision, with
//! nobody reading the stop. The state is read after the system has handled
//! each step, the logs and the armed deadline before the result, because
//! reading an expired stop expires it.
//!
//! Each run is replayed twice: once reading the stop through its blocking
//! wait, and once through `.await` (#1742), where a task polls the stop with
//! a counting waker at the end of each step and reads its result only from
//! that poll. That poll is the look at the stop, so in this replay it comes
//! before the armed deadline is read; no run moves the clock past the
//! deadline without running the timer's decisions in the same step. The
//! awaiting task must be woken exactly once when a stop it found pending
//! settles, and dropping the stop must let go of its waker.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as MbtResult, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::{DebugSettings, SchedulerSettings};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::IllegalStateError;
use crate::kernel::actor::logging::{Debug, LogEvent};
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::graceful_stop::graceful_stop_with;
use crate::kernel::pattern::{AskError, GracefulStopFuture};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};

const SPEC: &str = "../../crates/actor/kernel/specs/interface/graceful_stop_contract.qnt";
const SEED: &str = "0x1649";
const RUNS: [&str; 7] = [
  "stopTest",
  "alreadyStoppedTest",
  "otherReplyTest",
  "foreignTerminatedTest",
  "expireTest",
  "unreadExpireTest",
  "unreadStopTest",
];
/// The stop's timeout on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);
/// How far `Expire` moves the manual clock: past the deadline, with room for
/// the real time between syncing the clock and taking the deadline.
const EXPIRE_BY: Duration = Duration::from_secs(3600);
/// The wait limit for reading a stop that has completed. A wait reads its
/// limit on the host's clock, so a limit short of the manual clock's reading
/// would hide a stop that timed out on it.
const READ_LIMIT: Duration = Duration::from_secs(3600);

/// The stop message, which the target counts and does not stop on.
#[derive(Clone)]
struct Linger;

/// What the target has seen and whether it has stopped.
#[derive(Default)]
struct TargetLog {
  stop_messages: usize,
  stopped: bool,
}

struct Target(Arc<Mutex<TargetLog>>);

impl Actor for Target {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Linger>().is_some() {
      self.0.lock().stop_messages += 1;
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.lock().stopped = true;
    Ok(())
  }
}

/// How the replay reads the stop's result.
#[derive(Clone, Copy, Debug)]
enum Read {
  /// Through `try_await_result`, on the replaying thread.
  Wait,
  /// Through `Future::poll`, as a task that `.await`s the stop.
  Await,
}

/// The waker of the task that awaits the stop, which counts its wakes.
#[derive(Default)]
struct CountingWake(AtomicUsize);

impl CountingWake {
  fn wakes(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for CountingWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// The death watch lines the system logged about the target.
#[derive(Default)]
struct WatchLog {
  watched: Vec<String>,
  unwatched: usize,
}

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
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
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
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    self.inner.max_frequency()
  }

  fn is_ticking_here(&self) -> bool {
    self.inner.is_ticking_here()
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.inner.close()
  }
}

struct Fixture {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  armed: Arc<AtomicUsize>,
  target: ActorRef,
  target_log: Arc<Mutex<TargetLog>>,
  watch_log: Arc<Mutex<WatchLog>>,
  stop: Option<GracefulStopFuture>,
  dropped: bool,
  /// The `Terminated` of the temporary watcher that a watcher of it got.
  ref_ends: Arc<Mutex<usize>>,
  read: Read,
  wake: Arc<CountingWake>,
  /// What the awaiting task's poll returned once the stop was ready.
  awaited: Option<Result<bool, AskError>>,
  /// Whether the awaiting task has found the stop pending.
  polled_pending: bool,
}

impl Fixture {
  fn new(read: Read) -> Self {
    let clock = Arc::new(ManualClock::default());
    let armed = Arc::new(AtomicUsize::new(0));
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock.clone() as Arc<dyn Clock>));
    let tracked = Arc::new(TrackedScheduler { inner: Arc::clone(&scheduler), armed: Arc::clone(&armed) });
    let setup = ActorSystemSetup::empty()
      .and(DebugSettings::defaults().with_lifecycle(true))
      .with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>))
      .with_setup(SchedulerSetup::new(move |_, _, _| tracked.clone() as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("GracefulStopMBT", Arc::new(ChannelBoundary::new()), setup);
    let target_log = Arc::new(Mutex::new(TargetLog::default()));
    let log = target_log.clone();
    let target = system.actor_of(Props::new(move || Target(log.clone())));
    let watch_log = Arc::new(Mutex::new(WatchLog::default()));
    let source = target.path().to_string();
    let lines = watch_log.clone();
    let listener = system.function_ref("watchLog", move |_sender: Option<&ActorRef>, message: Message| {
      let Some(event) = message.downcast_ref::<Debug>() else {
        return;
      };
      if event.log_source() != source {
        return;
      }
      if let Some(watcher) = event.message().and_then(|text| text.strip_prefix("now watched by ")) {
        lines.lock().watched.push(watcher.to_string());
      } else if event.message().is_some_and(|text| text.starts_with("no longer watched by ")) {
        lines.lock().unwatched += 1;
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
    system.run_until_idle();
    Self {
      system,
      clock,
      scheduler,
      armed,
      target,
      target_log,
      watch_log,
      stop: None,
      dropped: false,
      ref_ends: Arc::new(Mutex::new(0)),
      read,
      wake: Arc::new(CountingWake::default()),
      awaited: None,
      polled_pending: false,
    }
  }

  fn start(&mut self) {
    self.stop = Some(graceful_stop_with(&self.target, TIMEOUT, Message::new(Linger)));
    // The wheel takes the reservation in once it has caught up with the clock
    // (`LightArrayRevolverScheduler.scala:331-369`). A reservation that the clock
    // overtakes in the queue counts from the later time.
    while self.scheduler.next_tick() == TickOutcome::Advanced {}
  }

  /// Watches the temporary watcher from another reference, which gets the
  /// watcher's `Terminated` once the stop has settled, read or not.
  fn watch_the_watcher(&mut self) -> MbtResult {
    self.system.run_until_idle();
    let watcher = self.watcher()?;
    let ends = self.ref_ends.clone();
    let watched_path = watcher.path().to_string();
    let probe = self.system.function_ref("refWatcher", move |_sender: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|ended| ended.target().path().to_string() == watched_path) {
        *ends.lock() += 1;
      }
    });
    drop(watcher.send_system_message(SystemMessage::Watch { watchee: watcher.clone(), watcher: probe }));
    Ok(())
  }

  fn stop_target(&mut self) {
    self.target.tell(PoisonPill, self.target.no_sender());
  }

  /// The temporary watcher, resolved from the path the target logged it
  /// under.
  fn watcher(&self) -> MbtResult<ActorRef> {
    let watched = self.watch_log.lock().watched.first().cloned();
    let watched = watched.ok_or_else(|| IllegalStateError::new("the target was never watched".into()))?;
    let path = watched.trim_start_matches("Actor[").trim_end_matches(']');
    let path = path.split('#').next().unwrap_or(path);
    let path = ActorPath::from_string(path)
      .ok_or_else(|| IllegalStateError::new(format!("unreadable watcher path {watched}")))?;
    Ok(self.system.resolve_actor_ref(&path))
  }

  fn step(&mut self, action: &str) -> MbtResult {
    match action {
      | "Start" => {
        self.start();
        self.watch_the_watcher()?;
      },
      | "StartStopped" => {
        self.stop_target();
        self.system.run_until_idle();
        self.start();
      },
      | "TargetStops" => self.stop_target(),
      | "OtherReply" => self.watcher()?.tell("not a Terminated", self.target.no_sender()),
      | "ForeignTerminated" => {
        let other = self.system.function_ref("other", |_sender: Option<&ActorRef>, _message: Message| {});
        self.watcher()?.tell(Terminated::new(other, true, false), self.target.no_sender());
      },
      | "Expire" => {
        self.clock.advance(EXPIRE_BY);
        while self.scheduler.next_tick() == TickOutcome::Advanced {}
      },
      | "DropFuture" => {
        drop(self.stop.take());
        self.dropped = true;
        let kept = Arc::strong_count(&self.wake) - 1;
        if kept != 0 {
          return Err(
            IllegalStateError::new(format!("DropFuture: the dropped stop still holds {kept} awaiting wakers")).into(),
          );
        }
      },
      | other => return Err(IllegalStateError::new(format!("unexpected graceful stop action {other}")).into()),
    }
    self.system.run_until_idle();
    match self.read {
      | Read::Wait => Ok(()),
      | Read::Await => self.poll_stop(action),
    }
  }

  /// Polls the stop as the task that awaits it, until it is ready.
  fn poll_stop(&mut self, action: &str) -> MbtResult {
    let Some(stop) = self.stop.as_mut() else {
      return Ok(());
    };
    if self.awaited.is_some() {
      return Ok(());
    }
    let waker = Waker::from(self.wake.clone());
    let wakes = self.wake.wakes();
    match Pin::new(stop).poll(&mut Context::from_waker(&waker)) {
      | Poll::Ready(result) => {
        if self.polled_pending && wakes != 1 {
          return Err(
            IllegalStateError::new(format!(
              "{action}: the stop settled after a pending poll and woke its task {wakes} times, not once"
            ))
            .into(),
          );
        }
        self.awaited = Some(result);
      },
      | Poll::Pending => {
        if wakes != 0 {
          return Err(IllegalStateError::new(format!("{action}: the pending stop woke its task {wakes} times")).into());
        }
        self.polled_pending = true;
      },
    }
    Ok(())
  }

  fn observe(&self) -> MbtResult<StopState> {
    let (target_alive, stop_messages) = {
      let log = self.target_log.lock();
      (!log.stopped, log.stop_messages)
    };
    let (watches, unwatches) = {
      let log = self.watch_log.lock();
      (log.watched.len(), log.unwatched)
    };
    let deadline_armed = self.armed.load(Ordering::SeqCst) > 0;
    let outcome = match (&self.stop, self.dropped, self.read) {
      | (_, true, _) => Outcome::Unread,
      | (None, false, _) => Outcome::Pending,
      | (Some(_), false, Read::Await) => match &self.awaited {
        | None => Outcome::Pending,
        | Some(result) => outcome_of(result)?,
      },
      | (Some(stop), false, Read::Wait) if !stop.is_completed() => Outcome::Pending,
      | (Some(stop), false, Read::Wait) => outcome_of(&stop.try_await_result(READ_LIMIT))?,
    };
    Ok(StopState {
      outcome,
      target_alive,
      watched: target_alive && watches > unwatches,
      unwatches,
      stop_messages,
      deadline_armed,
      ref_ends: *self.ref_ends.lock(),
    })
  }
}

fn outcome_of(result: &Result<bool, AskError>) -> MbtResult<Outcome> {
  match result {
    | Ok(true) => Ok(Outcome::Stopped),
    | Ok(false) => Ok(Outcome::NotStopped),
    | Err(AskError::AskTimedOut(_)) => Ok(Outcome::TimedOut),
    | Err(other) => Err(IllegalStateError::new(format!("unexpected stop result {other:?}")).into()),
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Stopped,
  NotStopped,
  TimedOut,
  Unread,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StopState {
  outcome: Outcome,
  target_alive: bool,
  watched: bool,
  unwatches: usize,
  stop_messages: usize,
  deadline_armed: bool,
  ref_ends: usize,
}

struct StopDriver {
  fixture: Option<Fixture>,
  read: Read,
}

impl StopDriver {
  const fn new(read: Read) -> Self {
    Self { fixture: None, read }
  }
}

impl ReplayDriver for StopDriver {
  type State = StopState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    if step.action_taken() == "Init" {
      self.fixture = Some(Fixture::new(self.read));
      return Ok(());
    }
    self
      .fixture
      .as_mut()
      .ok_or_else(|| IllegalStateError::new("trace has not started".into()))?
      .step(step.action_taken())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StopDriver {
  type State = StopState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StopDriver> for StopState {
  fn from_driver(driver: &StopDriver) -> MbtResult<Self> {
    driver.fixture.as_ref().ok_or_else(|| IllegalStateError::new("trace has not started".into()))?.observe()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_graceful_stop_follows_each_run_of_its_model() {
  let mut failures = Vec::new();
  for (read, run) in [Read::Wait, Read::Await].into_iter().flat_map(|read| RUNS.map(|run| (read, run))) {
    let config = TestRunner {
      test_name: format!("{run} ({read:?})"),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, StopDriver::new(read))
    } else {
      run_test(StopDriver::new(read), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run} ({read:?}): {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real graceful stop does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant breaks one rule of the model, and the real
// graceful stop rejects the run it changes, at the step it changes and on
// the field the rule decides, whether the stop is read by a blocking wait or
// by `.await`.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_graceful_stop_rejects_each_mutant_of_its_model() {
  let unwatches: fn(&StopState, &StopState) -> bool = |model, rust| model.unwatches != rust.unwatches;
  let armed: fn(&StopState, &StopState) -> bool = |model, rust| model.deadline_armed != rust.deadline_armed;
  let outcome: fn(&StopState, &StopState) -> bool = |model, rust| model.outcome != rust.outcome;
  let ref_ends: fn(&StopState, &StopState) -> bool = |model, rust| model.ref_ends != rust.ref_ends;
  let mutants: [RunMutant<'_, StopState>; 8] = [
    // A completed stop keeps its deadline armed.
    RunMutant {
      name: "settle-keeps-deadline",
      from: "      deadlineArmed: false,\n      refEnds:",
      to: "      deadlineArmed: r.deadlineArmed,\n      refEnds:",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: armed,
    },
    // Any other message completes the stop without unwatching the target.
    RunMutant {
      name: "other-reply-keeps-watch",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), OtherReply)",
      to: "transition({ ...s, outcome: shown(s, NotStopped), watched: false, deadlineArmed: false }, nextSettled(settled, NotStopped), OtherReply)",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: unwatches,
    },
    // The deadline fails the stop without unwatching the target.
    RunMutant {
      name: "expiry-keeps-watch",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled != Pending) s else { ...s, outcome: shown(s, TimedOut), watched: false, deadlineArmed: false }, nextSettled(settled, TimedOut), Expire)",
      run: "unreadExpireTest",
      at: "Expire",
      differs: unwatches,
    },
    // A Terminated of another actor counts as the target's.
    RunMutant {
      name: "foreign-terminated-stops",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), ForeignTerminated)",
      to: "transition(settle(s, settled, Stopped), nextSettled(settled, Stopped), ForeignTerminated)",
      run: "foreignTerminatedTest",
      at: "ForeignTerminated",
      differs: outcome,
    },
    // The deadline still fails a stop the target's Terminated completed.
    RunMutant {
      name: "expiry-after-stop",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled == Stopped) { ...s, outcome: shown(s, TimedOut) } else settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      run: "stopTest",
      at: "Expire",
      differs: outcome,
    },
    // Dropping the unread stop cancels its deadline, so nobody unwatches.
    RunMutant {
      name: "drop-cancels-deadline",
      from: "transition({ ...s, outcome: Unread }, settled, DropFuture)",
      to: "transition({ ...s, outcome: Unread, deadlineArmed: false }, settled, DropFuture)",
      run: "unreadExpireTest",
      at: "DropFuture",
      differs: armed,
    },
    // The path of the ref does not resolve to it, so a message sent to that
    // path never reaches the ref (the system before #1649 resolved no child
    // of `/temp`).
    RunMutant {
      name: "unresolved-watcher",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), OtherReply)",
      to: "transition(s, settled, OtherReply)",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: outcome,
    },
    // After the caller dropped the stop, the deadline decides the result of
    // a ref the target's Terminated already completed, a second time.
    RunMutant {
      name: "expiry-after-drop-decides-again",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled != Pending) { ...s, refEnds: s.refEnds + 1 } else settle(s, settled, TimedOut), TimedOut, Expire)",
      run: "unreadStopTest",
      at: "Expire",
      differs: ref_ends,
    },
  ];
  for read in [Read::Wait, Read::Await] {
    assert_rejects_run_mutants(SPEC, SEED, &mutants, || StopDriver::new(read));
  }
}
