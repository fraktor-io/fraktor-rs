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
//! `specs/interface/tokio_timed_wait_contract.qnt` (#3287).
//!
//! Every wait and every raise runs on the thread that the model names: a plain
//! thread, the thread of a current-thread runtime, the one worker of a
//! multi-thread runtime, or a thread of `spawn_blocking`.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env,
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_tokio::TokioSignal;
use fraktor_actor_port::{
  timed_wait::{CannotBlock, WaitOutcome},
  WakeSignal,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::runtime::{Builder, Runtime};

const SPEC: &str = "specs/interface/tokio_timed_wait_contract.qnt";
const SEED: &str = "0x3287";
/// Longer than any step takes, so that only a raise ends the wait.
const LONG_LIMIT: Duration = Duration::from_secs(60);
const SHORT_LIMIT: Duration = Duration::from_millis(2);
/// How long an answer that has to come may take.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// How long a wait that has to block is watched for an answer.
const QUIET_LIMIT: Duration = Duration::from_millis(5);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Caller {
  OutsideThread,
  CurrentThread,
  Worker,
  BlockingThread,
}

const THREADS: [Caller; 4] = [Caller::OutsideThread, Caller::CurrentThread, Caller::Worker, Caller::BlockingThread];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Shown {
  blocked: BTreeSet<Caller>,
  answer: Answer,
  asker: Caller,
}

impl Default for Shown {
  fn default() -> Self {
    Self { blocked: BTreeSet::new(), answer: Answer::NotAsked, asker: Caller::OutsideThread }
  }
}

struct Replay {
  signal: Arc<TokioSignal>,
  current_thread: Arc<Runtime>,
  one_worker: Option<Runtime>,
  answers: Receiver<(Caller, Answer)>,
  answer_to: Sender<(Caller, Answer)>,
  shown: Shown,
  /// Whether a raise is there that no wait has taken, so that the next wait
  /// has to end at once.
  raised: bool,
}

impl Replay {
  fn new() -> Self {
    let current_thread = Builder::new_current_thread().build().expect("a current-thread runtime");
    let one_worker = Builder::new_multi_thread().worker_threads(1).build().expect("a runtime with one worker");
    let (answer_to, answers) = channel();
    Self {
      signal: Arc::new(TokioSignal::new()),
      current_thread: Arc::new(current_thread),
      one_worker: Some(one_worker),
      answers,
      answer_to,
      shown: Shown::default(),
      raised: false,
    }
  }

  fn run_on(&self, thread: Caller, work: impl FnOnce() + Send + 'static) {
    let one_worker = self.one_worker.as_ref().expect("the runtime lives as long as the walk");
    match thread {
      | Caller::OutsideThread => drop(thread::spawn(work)),
      | Caller::CurrentThread => {
        let runtime = Arc::clone(&self.current_thread);
        drop(thread::spawn(move || runtime.block_on(async move { work() })));
      },
      | Caller::Worker => drop(one_worker.spawn(async move { work() })),
      | Caller::BlockingThread => drop(one_worker.spawn_blocking(work)),
    }
  }

  /// Starts a wait on `thread`, and takes its answer if it comes within
  /// `patience`.
  fn wait(&mut self, thread: Caller, limit: Duration, patience: Duration) {
    let (begun, has_begun) = channel();
    let (signal, answers) = (Arc::clone(&self.signal), self.answer_to.clone());
    self.run_on(thread, move || {
      begun.send(()).unwrap_or(());
      answers.send((thread, signal.wait_timeout(limit).into())).unwrap_or(());
    });
    has_begun.recv_timeout(dilated(SETTLE_LIMIT)).expect("the wait begins");
    self.shown.blocked.insert(thread);
    self.take_answer(patience);
  }

  fn take_answer(&mut self, patience: Duration) {
    if let Ok((asker, answer)) = self.answers.recv_timeout(patience) {
      self.shown.blocked.remove(&asker);
      self.shown.answer = answer;
      self.shown.asker = asker;
      self.raised &= answer != Answer::Signaled;
    }
  }

  fn raise(&mut self, thread: Caller) {
    let (ended, has_ended) = channel();
    let signal = Arc::clone(&self.signal);
    self.run_on(thread, move || {
      signal.notify();
      ended.send(()).unwrap_or(());
    });
    // A task that a blocked thread keeps from running raises nothing, so the
    // wait stays blocked where the model ends it.
    self.raised = has_ended.recv_timeout(dilated(SETTLE_LIMIT)).is_ok();
    if self.raised && !self.shown.blocked.is_empty() {
      self.take_answer(dilated(SETTLE_LIMIT));
    }
  }
}

impl Drop for Replay {
  /// Lets the waits go that a walk leaves behind.
  fn drop(&mut self) {
    for _ in 0..self.shown.blocked.len() {
      self.signal.notify();
      self.take_answer(dilated(SETTLE_LIMIT));
    }
    if let Some(runtime) = self.one_worker.take() {
      runtime.shutdown_background();
    }
  }
}

/// A step after which the model and the real wait differ. Steps after it in the
/// same walk are not played.
#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  thread: Caller,
  model: Shown,
  real: Shown,
}

#[derive(Debug, Default)]
struct Trail {
  step: usize,
  action: String,
  thread: Option<Caller>,
  diverged: bool,
  answers: BTreeSet<(Caller, Answer)>,
  /// The threads that waited, each with a thread whose raise ended the wait.
  woken: BTreeSet<(Caller, Caller)>,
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
      | (Some(trail), None) => (&other.state, &self.state, trail),
      | (None, Some(trail)) => (&self.state, &other.state, trail),
      | _ => return self.state == other.state,
    };
    let mut trail = trail.borrow_mut();
    if model != real && !trail.diverged {
      trail.diverged = true;
      let divergence = Divergence {
        step: trail.step,
        action: trail.action.clone(),
        thread: trail.thread.expect("init matches the real signal"),
        model: model.clone(),
        real: real.clone(),
      };
      trail.divergences.push(divergence);
    }
    true
  }
}

struct ReplayDriver {
  replay: Replay,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver {
  fn play(&mut self, action: &str, thread: Caller) {
    let played = &mut self.replay;
    let waiting = played.shown.blocked.first().copied();
    let settle = dilated(SETTLE_LIMIT);
    match action {
      | "raise" | "mutantStarvesTask" => played.raise(thread),
      | "waitLong" if thread != Caller::CurrentThread && !played.raised => {
        played.wait(thread, dilated(LONG_LIMIT), dilated(QUIET_LIMIT));
      },
      | "waitPastLimit" | "mutantRefusesMultiThread" | "mutantKeepsRaise" => {
        played.wait(thread, dilated(SHORT_LIMIT), settle);
      },
      | "waitLong" | "mutantBlocksCurrentThread" | "mutantRefusalTakesRaise" | "mutantRefusalAsTimeout" => {
        played.wait(thread, dilated(LONG_LIMIT), settle);
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    let mut trail = self.trail.borrow_mut();
    trail.answers.insert((played.shown.asker, played.shown.answer));
    if let ("raise", Some(waiter), true) = (action, waiting, played.shown.blocked.is_empty()) {
      trail.woken.insert((waiter, thread));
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
    if action == "init" {
      let mut trail = self.trail.borrow_mut();
      (trail.step, trail.thread, trail.diverged) = (0, None, false);
      drop(trail);
      self.replay = Replay::new();
      return Ok(());
    }
    let thread = Caller::deserialize(step.nondet_pick("thread").expect("every step picks a thread").clone())?;
    let diverged = {
      let mut trail = self.trail.borrow_mut();
      trail.step += 1;
      trail.thread = Some(thread);
      action.clone_into(&mut trail.action);
      trail.diverged
    };
    if !diverged {
      self.play(action, thread);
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
    Ok(Self { state: driver.replay.shown.clone(), trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn replay(step: &str, max_samples: usize, max_steps: usize) -> Trail {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = ReplayDriver { replay: Replay::new(), trail: Rc::clone(&trail) };
  let config = Config {
    test_name: format!("tokio_timed_wait {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("tokio_timed_wait_contract")),
      init: Some(String::from("init")),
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
  .unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_timed_wait_matches_quint() {
  let trail = replay("step", 40, 12);
  assert!(trail.divergences.is_empty(), "the real wait left the model: {:#?}", trail.divergences);

  let current = [Answer::Signaled, Answer::Refused].map(|answer| (Caller::CurrentThread, answer));
  let others = [Caller::OutsideThread, Caller::Worker, Caller::BlockingThread];
  let waited = others.iter().flat_map(|thread| [(*thread, Answer::Signaled), (*thread, Answer::TimedOut)]);
  let all: BTreeSet<_> = [(Caller::OutsideThread, Answer::NotAsked)].into_iter().chain(current).chain(waited).collect();
  assert_eq!(trail.answers, all, "the walks see every answer on every thread");
  let woken: BTreeSet<_> = others.iter().flat_map(|waiter| THREADS.map(|raiser| (*waiter, raiser))).collect();
  assert_eq!(trail.woken, woken, "a raise on every thread ends a wait on every thread that can wait");
}

/// Plays a broken model and names every divergence as its action, its thread,
/// the answer of the model, or `None` while it leaves the thread blocked, and
/// the real answer.
fn divergences_of(step: &str) -> BTreeSet<(String, Caller, Option<Answer>, Answer)> {
  replay(step, 40, 4)
    .divergences
    .into_iter()
    .map(|found| {
      assert!(found.step > 0 && found.real.blocked.is_empty(), "the real wait has its answer: {found:?}");
      assert_eq!(found.real.asker, found.thread, "the real answer goes to the thread of the step: {found:?}");
      let model = (!found.model.blocked.contains(&found.thread)).then_some(found.model.answer);
      (found.action, found.thread, model, found.real.answer)
    })
    .collect()
}

// Negative controls: each broken model leaves the real wait at its own action,
// on every thread that the action names.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_timed_wait_rejects_each_mutant() {
  use Answer::{Refused, Signaled, TimedOut};
  use Caller::{BlockingThread, CurrentThread, OutsideThread, Worker};

  let mutants = [
    ("BlocksCurrentThread", None, vec![(CurrentThread, Refused)]),
    ("RefusesMultiThread", Some(Refused), vec![(Worker, TimedOut), (BlockingThread, TimedOut)]),
    ("StarvesTask", None, vec![(Worker, Signaled)]),
    ("RefusalTakesRaise", Some(Refused), vec![(CurrentThread, Signaled)]),
    ("RefusalAsTimeout", Some(TimedOut), vec![(CurrentThread, Refused)]),
    (
      "KeepsRaise",
      Some(Signaled),
      vec![(OutsideThread, TimedOut), (CurrentThread, Refused), (Worker, TimedOut), (BlockingThread, TimedOut)],
    ),
  ];
  for (name, model, real) in mutants {
    let found = divergences_of(&format!("mutantStep{name}"));
    let expected: BTreeSet<_> =
      real.into_iter().map(|(thread, real)| (format!("mutant{name}"), thread, model, real)).collect();
    assert_eq!(found, expected, "mutant{name} diverges at its own action, on each of its threads");
  }
}
