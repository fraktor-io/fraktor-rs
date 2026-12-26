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

//! Replays the runs of `specs/interface/ask_pipe_timeout_contract.qnt` against a real ask with a
//! deadline whose result is piped to two recipients, before and after it
//! replies or expires (#1455, #164, #2609, #2475).
//!
//! The asked system's scheduler runs on a manual clock supplied through
//! `ClockSetup`: `Expire` moves the clock past the deadline and drives the
//! asked system's scheduler, while `Look` moves the clock past the deadline
//! without driving the scheduler and calls `is_completed`, verifying that a
//! look never expires the ask (#2475) and never delivers piped messages on the
//! observer thread (`observerDeliveries == 0`). `Dispatch` drains each
//! recipient's dispatcher queue. The ask's result is read from one more
//! recipient on an inline observer system, piped to at the start, so
//! `outcome()` does not look at the ask itself. The recipients live in
//! separate observer systems so they outlive the termination of the asked
//! recipient's system (#1452).

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;

use fraktor_actor_port::{
  Clock, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::Status;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;

use super::super::AskFuture;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/ask_pipe_timeout_contract.qnt";
const SEED: &str = "0x1455";
const RUNS: [&str; 11] = [
  "pipeThenExpireTest",
  "expireThenPipeTest",
  "pipeThenLookThenDispatchTest",
  "lookThenPipeThenDispatchTest",
  "replyThenExpireTest",
  "expireThenReplyTest",
  "terminateThenExpireTest",
  "expireThenTerminateTest",
  "pipeThenFailTest",
  "failThenPipeTest",
  "terminateThenFailTest",
];
/// The ask's timeout on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);
/// How far `Expire` moves the manual clock past `TIMEOUT` so the wheel ticks
/// past the scheduled slot.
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
    self.drain();
  }

  fn drain(&self) {
    loop {
      let next = self.tasks.lock().pop_front();
      let Some(task) = next else {
        break;
      };
      task.run();
    }
  }

  fn pending(&self) -> usize {
    self.tasks.lock().len()
  }
}

struct QueuedExecutor {
  tasks: TaskQueue,
  holding: Arc<AtomicBool>,
}

impl DispatcherExecutor for QueuedExecutor {
  fn execute(&self, task: Runnable) -> CoreResult<(), RejectedExecution> {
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

fn observer_system(name: &str) -> (ActorSystem, QueuedDispatcher) {
  let dispatcher = QueuedDispatcher::default();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(dispatcher.clone()), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
    .with_setup(dispatchers);
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  dispatcher.hold();
  (system, dispatcher)
}

/// The messages one piped recipient got, whether it was piped to, and its
/// dedicated observer system and dispatcher queue.
struct Recipient {
  system: ActorSystem,
  dispatcher: QueuedDispatcher,
  piped: bool,
  received: Arc<Mutex<Vec<Message>>>,
}

impl Drop for Recipient {
  fn drop(&mut self) {
    // The end of the system waits for its default dispatcher.
    self.dispatcher.release();
    drop(self.system.terminate_and_run());
  }
}

impl Recipient {
  fn new(name: &str) -> Self {
    let (system, dispatcher) = observer_system(name);
    Self { system, dispatcher, piped: false, received: Arc::new(Mutex::new(Vec::new())) }
  }

  fn count(&self, pick: impl Fn(&Message) -> bool) -> usize {
    self.received.lock().iter().filter(|message| pick(message)).count()
  }

  fn total_received(&self) -> usize {
    self.received.lock().len()
  }

  fn observed(&self) -> Result<Piped> {
    let replies = self.count(|message| message.downcast_ref::<&str>() == Some(&"reply"));
    let failures = self.count(|message| is_timed_out_failure(message) || is_reply_failure(message));
    let total = self.received.lock().len();
    if replies + failures != total {
      return Err(IllegalStateException::new(format!("unexpected piped messages {:?}", self.received.lock())).into());
    }
    Ok(Piped { piped: self.piped, queued: self.dispatcher.pending(), replies, failures })
  }
}

fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<AskTimeoutException>().is_some())
}

fn is_reply_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<IllegalStateException>().is_some())
}

struct Fixture {
  /// The system of the asked recipient, which `Terminate` ends.
  system: ActorSystem,
  clock: Arc<ManualClock>,
  /// Inline observer system for the outcome probe (does not look at `future`).
  result_observer: ActorSystem,
  replier: Arc<Mutex<Option<ActorRef>>>,
  responder: ActorRef,
  future: AskFuture,
  /// The recipient piped to at the start, whose message is the ask's result.
  result: Arc<Mutex<Vec<Message>>>,
  first: Recipient,
  second: Recipient,
  observer_deliveries: usize,
}

impl Fixture {
  fn start() -> Self {
    let clock = Arc::new(ManualClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("AskPipeTimeoutMBT", Arc::new(ChannelBoundary::new()), setup);
    let mut result_observer = ActorSystem::new("AskPipeTimeoutMBTResult", Arc::new(ChannelBoundary::new()));
    let replier = Arc::new(Mutex::new(None));
    let captured = replier.clone();
    let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| {
      *captured.lock() = sender.cloned();
    });
    let future = responder.ask_with_timeout("question", Timeout::new(TIMEOUT));
    let result = Arc::new(Mutex::new(Vec::new()));
    let recorded = result.clone();
    future.pipe_to(
      result_observer
        .function_ref("result", move |_sender: Option<&ActorRef>, message: Message| recorded.lock().push(message)),
    );
    system.run_until_idle();
    result_observer.run_until_idle();
    Self {
      system,
      clock,
      result_observer,
      replier,
      responder,
      future,
      result,
      first: Recipient::new("AskPipeTimeoutMBTFirst"),
      second: Recipient::new("AskPipeTimeoutMBTSecond"),
      observer_deliveries: 0,
    }
  }

  fn pipe(&mut self, second: bool) {
    let recipient = if second { &mut self.second } else { &mut self.first };
    let received = recipient.received.clone();
    let name = if second { "second" } else { "first" };
    let target = recipient
      .system
      .function_ref(name, move |_sender: Option<&ActorRef>, message: Message| received.lock().push(message));
    recipient.piped = true;
    self.future.pipe_to(target);
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "PipeFirst" => self.pipe(false),
      | "PipeSecond" => self.pipe(true),
      | "Reply" => {
        let replier = self.replier.lock().clone();
        let replier = replier.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        replier.tell("reply", self.responder.clone());
      },
      | "Fail" => {
        let replier = self.replier.lock().clone();
        let replier = replier.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        replier.tell(Status::failure(IllegalStateException::new("failed".into())), self.responder.clone());
      },
      // Moves the clock past the deadline and drives the asked system's
      // scheduler, which runs the reserved timeout task.
      | "Expire" => {
        self.clock.advance(EXPIRE_ADVANCE);
      },
      // Moves the clock past the deadline without driving the scheduler and
      // inspects the ask (`is_completed`), verifying that a look neither
      // expires the ask (#2475) nor delivers piped messages synchronously.
      | "Look" => {
        self.clock.advance(EXPIRE_ADVANCE);
        let before = self.first.total_received() + self.second.total_received();
        let _completed = self.future.is_completed();
        let after = self.first.total_received() + self.second.total_received();
        self.observer_deliveries += after.saturating_sub(before);
      },
      | "Dispatch" => {
        self.first.dispatcher.drain();
        self.second.dispatcher.drain();
      },
      | "Terminate" => drop(self.system.terminate()),
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    if action != "Look" && !self.system.is_terminated() {
      self.system.run_until_idle();
    }
    self.result_observer.run_until_idle();
    self.first.system.run_until_idle();
    self.second.system.run_until_idle();
    Ok(())
  }

  /// The ask's result, as the recipient piped to at the start got it.
  fn outcome(&self) -> Result<Outcome> {
    let result = self.result.lock();
    Ok(match result.as_slice() {
      | [] => Outcome::Pending,
      | [message] if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | [message] if is_reply_failure(message) => Outcome::Failed,
      | [message] if is_timed_out_failure(message) => Outcome::TimedOut,
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    })
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  Failed,
  TimedOut,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Piped {
  piped: bool,
  queued: usize,
  replies: usize,
  failures: usize,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PipeState {
  outcome: Outcome,
  first: Piped,
  second: Piped,
  system_terminated: bool,
  observer_deliveries: usize,
}

#[derive(Default)]
struct PipeDriver(Option<Fixture>);

impl ReplayDriver for PipeDriver {
  type State = PipeState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Start" {
      self.0 = Some(Fixture::start());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PipeDriver {
  type State = PipeState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<PipeDriver> for PipeState {
  fn from_driver(driver: &PipeDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let first = fixture.first.observed()?;
    let second = fixture.second.observed()?;
    Ok(Self {
      outcome: fixture.outcome()?,
      first,
      second,
      system_terminated: fixture.system.is_terminated(),
      observer_deliveries: fixture.observer_deliveries,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_pipes_its_reply_or_its_expiry_once_mbt() {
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
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, PipeDriver::default())
    } else {
      run_test(PipeDriver::default(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls (#853, #164): each mutant breaks one rule of the model,
// and the real ask rejects the run it changes, at the first state that differs
// and on what the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_rejects_each_mutant_of_its_pipe() {
  let failures: fn(&PipeState, &PipeState) -> bool = |model, rust| {
    (model.first.failures, model.second.failures, model.first.queued, model.second.queued)
      != (rust.first.failures, rust.second.failures, rust.first.queued, rust.second.queued)
  };
  let replies: fn(&PipeState, &PipeState) -> bool = |model, rust| {
    (model.first.replies, model.second.replies, model.first.queued, model.second.queued)
      != (rust.first.replies, rust.second.replies, rust.first.queued, rust.second.queued)
  };
  let observer: fn(&PipeState, &PipeState) -> bool = |model, rust| {
    (model.observer_deliveries, model.first.queued, model.first.failures)
      != (rust.observer_deliveries, rust.first.queued, rust.first.failures)
  };
  let mutants: [RunMutant<'_, PipeState>; 9] = [
    // #1452: the termination of the asked recipient's system leaves the
    // deadline running, so the pending ask still expires.
    RunMutant {
      name: "termination-keeps-deadline",
      from: "transition(if (s.systemTerminated) s else complete(s, TimedOut), Expire)",
      to: "transition(complete(s, TimedOut), Expire)",
      run: "terminateThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #1455: the expiry drops the recipients piped to before it.
    RunMutant {
      name: "expiry-drops-the-piped",
      from: "else if (outcome == TimedOut) { ...p, queued: p.queued + 1 }\n    else p",
      to: "else p",
      run: "pipeThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #1863: a pre-deadline Status.Failure drops the recipients piped to before it.
    RunMutant {
      name: "fail-drops-the-piped",
      from: "else if (outcome == Failed) { ...p, queued: p.queued + 1 }",
      to: "else if (outcome == Failed) p",
      run: "pipeThenFailTest",
      at: "Fail",
      differs: failures,
    },
    // #1455: a pipe after the expiry sends nothing.
    RunMutant {
      name: "pipe-after-expiry-silent",
      from: "else deliver({ ...p, piped: true }, outcome)",
      to: "else if (outcome == TimedOut) { ...p, piped: true }\n    else deliver({ ...p, piped: true }, outcome)",
      run: "expireThenPipeTest",
      at: "PipeFirst",
      differs: failures,
    },
    // A reply after the expiry is piped too.
    RunMutant {
      name: "reply-after-expiry-piped",
      from: "if (r.outcome != Pending) r",
      to: "if (r.outcome != Pending and outcome == TimedOut) r\n    else if (r.outcome != Pending) { ...r, first: if (r.first.piped) deliver(r.first, outcome) else r.first }",
      run: "expireThenReplyTest",
      at: "Reply",
      differs: replies,
    },
    // The deadline after a reply pipes a failure too.
    RunMutant {
      name: "expiry-after-reply-piped",
      from: "transition(if (s.systemTerminated) s else complete(s, TimedOut), Expire)",
      to: "transition(if (s.systemTerminated) s else if (s.outcome == Replied) { ...s, first: deliver(s.first, TimedOut) } else complete(s, TimedOut), Expire)",
      run: "replyThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #2475: looking at an ask past its deadline expires it instead of
    // leaving it pending until the asked system's scheduler runs. The run ends
    // at the look: `expire` is disabled once the ask has timed out, and
    // `quint test` writes no trace for a run with a disabled step.
    RunMutant {
      name: "look-expires-ask",
      from: concat!(
        ".then(look).expect(s.outcome == Pending and s.first.queued == 0 and s.first.failures == 0 ",
        "and s.observerDeliveries == 0 and invariant)\n",
        "    .then(expire).expect(s.outcome == TimedOut and s.first.queued == 1 and s.first.failures == 0 ",
        "and s.observerDeliveries == 0 and invariant)\n",
        "    .then(dispatch).expect(s.outcome == TimedOut and s.first.queued == 0 and s.first.failures == 1 ",
        "and s.observerDeliveries == 0 and invariant)",
      ),
      to: ".then(transition(complete(s, TimedOut), Look))",
      run: "pipeThenLookThenDispatchTest",
      at: "Look",
      differs: observer,
    },
    // #2609: a reply to a piped ask delivers synchronously on the replying
    // thread instead of queueing on the dispatcher.
    RunMutant {
      name: "reply-delivers-on-replier",
      from: "if (outcome == Replied) { ...p, queued: p.queued + 1 }",
      to: "if (outcome == Replied) { ...p, replies: p.replies + 1 }",
      run: "replyThenExpireTest",
      at: "Reply",
      differs: replies,
    },
    // #2609: pipe_to after a reply delivers synchronously on the calling
    // thread instead of queueing on the dispatcher.
    RunMutant {
      name: "pipe-after-reply-delivers-inline",
      from: "else deliver({ ...p, piped: true }, outcome)",
      to: "else if (outcome == Replied) { ...p, piped: true, replies: p.replies + 1 }\n    else deliver({ ...p, piped: true }, outcome)",
      run: "replyThenExpireTest",
      at: "PipeSecond",
      differs: replies,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, PipeDriver::default);
}
