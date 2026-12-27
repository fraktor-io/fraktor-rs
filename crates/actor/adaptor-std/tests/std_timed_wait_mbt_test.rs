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

//! Real-path `quint-connect` replay of
//! `specs/interface/std_timed_wait_contract.qnt` (#3287).
//!
//! The signal is the one that `StdExecutionHost` makes, the pool a real
//! [`ForkJoinExecutor`] of one worker, and the host with one execution context
//! a [`WakeSignal`] that keeps the port's default `wait_timeout`.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env,
  num::NonZeroUsize,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_std::{
  thread_pool::{ForkJoinConfig, ForkJoinExecutor},
  StdExecutionHost,
};
use fraktor_actor_port::{
  timed_wait::{CannotBlock, WaitOutcome},
  DispatcherExecutor, ExecutionHost, Runnable, WakeSignal,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "specs/interface/std_timed_wait_contract.qnt";
const SEED: &str = "0x3287";
/// Longer than any step takes, so that only a raise ends the wait.
const LONG_LIMIT: Duration = Duration::from_secs(60);
const SHORT_LIMIT: Duration = Duration::from_millis(2);
const SETTLE_LIMIT: Duration = Duration::from_secs(5);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Caller {
  PoolWorker,
  OwnThread,
  SingleContext,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Wait {
  #[default]
  Idle,
  Waiting,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  NotAsked,
  Signaled,
  TimedOut,
  Refused,
}

impl From<Result<WaitOutcome, CannotBlock>> for Answer {
  fn from(answer: Result<WaitOutcome, CannotBlock>) -> Self {
    match answer {
      | Ok(WaitOutcome::Signaled) => Self::Signaled,
      | Ok(WaitOutcome::TimedOut) => Self::TimedOut,
      | Err(CannotBlock) => Self::Refused,
    }
  }
}

/// The part of the model's `state` that a caller can see.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Shown {
  wait: Wait,
  answer: Answer,
  ran: i64,
}

/// The signal of a host that runs the actors on the context that would wait.
#[derive(Default)]
struct SingleContextSignal(AtomicBool);

impl WakeSignal for SingleContextSignal {
  fn notify(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.0.swap(false, Ordering::SeqCst)
  }
}

struct Replay {
  caller: Caller,
  signal: Arc<dyn WakeSignal>,
  pool: ForkJoinExecutor,
  answers: (Sender<Answer>, Receiver<Answer>),
  shown: Shown,
  /// Whether a raise is there that no wait has taken, so that the next wait
  /// has to end at once.
  raised: bool,
}

impl Replay {
  fn new(caller: Caller) -> Self {
    let config = ForkJoinConfig::new(NonZeroUsize::MIN)
      .with_max_pool_size(NonZeroUsize::new(2).expect("two threads"))
      .with_minimum_runnable(1);
    let signal: Arc<dyn WakeSignal> = match caller {
      | Caller::SingleContext => Arc::new(SingleContextSignal::default()),
      | Caller::PoolWorker | Caller::OwnThread => {
        Arc::from(StdExecutionHost.new_wait_signal().expect("the std host can block"))
      },
    };
    Self {
      caller,
      signal,
      pool: ForkJoinExecutor::with_config("mbt-timed-wait", config),
      answers: channel(),
      shown: Shown::default(),
      raised: false,
    }
  }

  fn submit(&self, task: impl FnOnce() + Send + 'static) {
    assert!(self.pool.execute(Runnable::new(task)).is_ok(), "the pool takes the task");
  }

  /// Starts a wait on the thread of the caller, and returns once it is there.
  fn begin_wait(&mut self, limit: Duration) {
    let (begun, has_begun) = channel();
    let (signal, answers) = (Arc::clone(&self.signal), self.answers.0.clone());
    let wait = move || {
      begun.send(()).unwrap_or(());
      answers.send(signal.wait_timeout(limit).into()).unwrap_or(());
    };
    match self.caller {
      | Caller::PoolWorker => self.submit(wait),
      | Caller::OwnThread => drop(thread::spawn(wait)),
      | Caller::SingleContext => wait(),
    }
    has_begun.recv_timeout(dilated(SETTLE_LIMIT)).expect("the wait begins");
    self.shown.wait = Wait::Waiting;
  }

  /// Takes the answer of the wait, if it comes in time.
  fn end_wait(&mut self) {
    if let Ok(answer) = self.answers.1.recv_timeout(dilated(SETTLE_LIMIT)) {
      self.shown = Shown { wait: Wait::Idle, answer, ..self.shown };
      self.raised &= answer != Answer::Signaled;
    }
  }

  fn raise_from_outside(&mut self) {
    self.raised = true;
    self.signal.notify();
    self.end_wait_if_waiting();
  }

  /// Hands the raise to the pool, as the actor that answers runs on it.
  fn raise_from_pool(&mut self) {
    let (ended, has_ended) = channel();
    let signal = Arc::clone(&self.signal);
    self.submit(move || {
      signal.notify();
      ended.send(()).unwrap_or(());
    });
    if has_ended.recv_timeout(dilated(SETTLE_LIMIT)).is_ok() {
      self.shown.ran += 1;
      self.raised = true;
      self.end_wait_if_waiting();
    }
  }

  fn end_wait_if_waiting(&mut self) {
    if self.shown.wait == Wait::Waiting {
      self.end_wait();
    }
  }
}

impl Drop for Replay {
  /// Lets a wait go that a walk leaves behind.
  fn drop(&mut self) {
    self.signal.notify();
    self.end_wait_if_waiting();
    self.pool.shutdown();
  }
}

/// A step after which the model and the real wait differ. Steps after it in the
/// same walk are not played.
#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Shown,
  real: Shown,
}

#[derive(Debug, Default)]
struct Trail {
  step: usize,
  action: String,
  diverged: bool,
  waits_ended_by_the_pool: usize,
  answers: BTreeSet<Answer>,
  divergences: Vec<Divergence>,
}

#[derive(Debug, Default, Deserialize)]
struct Observed {
  state: Shown,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl PartialEq for Observed {
  /// Writes a difference into the trail, so that a test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, real, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other.state, self.state, trail),
      | (None, Some(trail)) => (self.state, other.state, trail),
      | _ => return self.state == other.state,
    };
    let mut trail = trail.borrow_mut();
    if model != real && !trail.diverged {
      let (step, action) = (trail.step, trail.action.clone());
      trail.diverged = true;
      trail.divergences.push(Divergence { step, action, model, real });
    }
    true
  }
}

struct ReplayDriver {
  replay: Replay,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver {
  fn play(&mut self, action: &str) {
    let played = &mut self.replay;
    let was_waiting = played.shown.wait == Wait::Waiting;
    let raised = played.raised;
    match action {
      | "raiseFromOutside" => played.raise_from_outside(),
      | "raiseFromPool" | "mutantStarvedTask" => played.raise_from_pool(),
      | "waitLong" => {
        played.begin_wait(dilated(LONG_LIMIT));
        if raised {
          played.end_wait();
        }
      },
      | "waitPastLimit" | "mutantTimeoutAsSignal" | "mutantKeepsRaise" => {
        played.begin_wait(dilated(SHORT_LIMIT));
        played.end_wait();
      },
      | "waitRefused" | "mutantRefusalAsTimeout" => {
        played.begin_wait(dilated(LONG_LIMIT));
        played.end_wait();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    let mut trail = self.trail.borrow_mut();
    trail.answers.insert(played.shown.answer);
    if action == "raiseFromPool" && was_waiting && played.caller == Caller::PoolWorker {
      trail.waits_ended_by_the_pool += usize::from(played.shown.wait == Wait::Idle);
    }
  }
}

impl ItfReplayDriver for ReplayDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    let caller = match action {
      | "init" => Some(Caller::deserialize(step.nondet_pick("caller").expect("init picks a caller").clone())?),
      | "initPoolWorker" => Some(Caller::PoolWorker),
      | "initOwnThread" => Some(Caller::OwnThread),
      | "initSingleContext" => Some(Caller::SingleContext),
      | _ => None,
    };
    let diverged = {
      let mut trail = self.trail.borrow_mut();
      trail.step = if caller.is_some() { 0 } else { trail.step + 1 };
      trail.diverged &= caller.is_none();
      action.clone_into(&mut trail.action);
      trail.diverged
    };
    if let Some(caller) = caller {
      self.replay = Replay::new(caller);
    } else if !diverged {
      self.play(action);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for Observed {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    Ok(Self { state: driver.replay.shown, trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn replay(init: &str, step: &str, max_samples: usize, max_steps: usize) -> Trail {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = ReplayDriver { replay: Replay::new(Caller::OwnThread), trail: Rc::clone(&trail) };
  let config = Config {
    test_name: format!("std_timed_wait {init} {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("std_timed_wait_contract")),
      init: Some(String::from(init)),
      step: Some(String::from(step)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{init}/{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_timed_wait_matches_quint() {
  let trail = replay("init", "step", 40, 12);
  assert!(trail.divergences.is_empty(), "the real wait left the model: {:#?}", trail.divergences);
  assert!(trail.waits_ended_by_the_pool > 0, "a walk raises the signal from the pool of the waiting worker");
  let all = BTreeSet::from([Answer::NotAsked, Answer::Signaled, Answer::TimedOut, Answer::Refused]);
  assert_eq!(trail.answers, all, "the walks see every answer");
}

/// Plays a broken model and names every divergence as its action, the answer of
/// the model, the real answer, and the tasks that ran in each.
fn divergences_of(init: &str, step: &str) -> BTreeSet<(String, Answer, Answer, bool)> {
  let trail = replay(init, step, 5, 6);
  trail
    .divergences
    .into_iter()
    .map(|found| {
      assert!(found.step > 0, "{init} itself matches the real wait: {found:?}");
      (found.action, found.model.answer, found.real.answer, found.model.ran < found.real.ran)
    })
    .collect()
}

// Negative controls: each broken model leaves the real wait at its own action.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_timed_wait_rejects_each_mutant() {
  let mutants = [
    ("initPoolWorker", "StarvedTask", (Answer::NotAsked, Answer::Signaled, true)),
    ("initOwnThread", "TimeoutAsSignal", (Answer::Signaled, Answer::TimedOut, false)),
    ("initOwnThread", "KeepsRaise", (Answer::Signaled, Answer::TimedOut, false)),
    ("initSingleContext", "RefusalAsTimeout", (Answer::TimedOut, Answer::Refused, false)),
  ];
  for (init, name, (model, real, task_starves)) in mutants {
    let found = divergences_of(init, &format!("mutantStep{name}"));
    let expected = BTreeSet::from([(format!("mutant{name}"), model, real, task_starves)]);
    assert_eq!(found, expected, "mutant{name} diverges at its own action only");
  }
}
