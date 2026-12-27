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

//! Replays `actor_selection_ask_contract.qnt` on real actor selections.

// Replays the named runs of `../kernel/specs/interface/actor_selection_ask_contract.qnt` on a real
// selection ask and `resolve_one` (the quint job). The negative control
// (#1160) replays the run of each of four mutants of the spec, without the
// runs' expectations: the second ask reuses the first one's sender, a clock
// replacement expires the timed ask, a zero caller wait resolves the
// selection before its `Identify` is delivered, and the `Identify` of a
// missing path waits for a drive of the system (#1748). The replay must stop
// at the command the mutant changes, on the field it changes.
//
// The `resolve_one` runs and the mutants are replayed twice: once reading the
// resolution through its blocking wait, and once through `.await` (#1742),
// where a task polls the `ResolveOneFuture` with a counting waker and reads
// the resolution only from that poll. A zero caller wait is a poll that finds
// the identification pending, and the task must be woken exactly once when
// the identification is delivered. A missing path is read as soon as
// `resolve_one` returns, without any drive of the system, in both modes.

use core::{
  future::Future,
  pin::Pin,
  result,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  cell::RefCell,
  env, fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::Wake,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_selection::{ResolveOneError, ResolveOneFuture};
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::{test_actors::echo_actor_props, test_kit::TestProbe, test_kit_extension::TestTimeFactor};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{self, run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum AskResult {
  NoAsk,
  AwaitingReply,
  WaitLimit,
  DeadlineExpired,
  Reply(String),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum ResolveResult {
  NoResolve,
  IdentifyQueued,
  WaitLimitWithIdentifyQueued,
  IdentifiedTarget,
  ActorNotFound,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  timed: AskResult,
  untimed: AskResult,
  distinct_senders: bool,
  resolution: ResolveResult,
}

/// How the replay reads the resolution of `resolve_one`.
#[derive(Clone, Copy, Debug)]
enum Read {
  /// Through `try_await_result`, on the replaying thread.
  Wait,
  /// Through `Future::poll`, as a task that `.await`s the resolution.
  Await,
}

/// The waker of the task that awaits the resolution, which counts its wakes.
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

struct PendingAsk {
  future: AskFuture,
  sender: ActorRef,
  observed: AskResult,
}

impl PendingAsk {
  fn poll(&mut self) -> Result {
    self.observed = match self.future.try_await_result(Duration::ZERO) {
      | Ok(reply) => AskResult::Reply(reply.downcast_ref::<String>().expect("expected reply payload").clone()),
      | Err(AskError::WaitTimedOut) => {
        assert!(!self.future.is_completed(), "an exhausted caller wait must leave the ask pending");
        AskResult::WaitLimit
      },
      | Err(AskError::AskTimedOut(_)) => AskResult::DeadlineExpired,
      | Err(error) => return Err(io::Error::other(format!("unexpected ask error {error:?}")).into()),
    };
    Ok(())
  }

  fn reply(&mut self, probe: &TestProbe, message: String) -> Result {
    probe.send(&self.sender, message);
    self.poll()
  }

  fn expire(&mut self) -> Result {
    self.observed = match self.future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))) {
      | Err(AskError::AskTimedOut(_)) => {
        assert!(self.future.is_completed(), "an expired ask must be completed");
        AskResult::DeadlineExpired
      },
      | other => return Err(io::Error::other(format!("expected AskTimedOut on expire, got {other:?}")).into()),
    };
    Ok(())
  }
}

struct SelectionAskDriver {
  system: ActorSystem,
  probe: TestProbe,
  target: ActorRef,
  timed: Option<PendingAsk>,
  untimed: Option<PendingAsk>,
  identify: Option<ResolveOneFuture>,
  resolve_path: Option<ActorPath>,
  resolution: ResolveResult,
  read: Read,
  wake: Arc<CountingWake>,
}

impl SelectionAskDriver {
  fn new(read: Read) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(Duration::from_millis(10)));
    let mut system = ActorSystem::with_setup("SelectionAskModel", Arc::new(ChannelBoundary::new()), setup);
    let probe = TestProbe::new(&mut system);
    let target = system.actor_of_named(echo_actor_props(), "identify-target").expect("spawn identify target");
    Self {
      system,
      probe,
      target,
      timed: None,
      untimed: None,
      identify: None,
      resolve_path: None,
      resolution: ResolveResult::NoResolve,
      read,
      wake: Arc::new(CountingWake::default()),
    }
  }

  fn start_ask(&mut self, question: &'static str, timeout: Option<Timeout>, expect_pending: bool) -> PendingAsk {
    let selection = self.system.actor_selection(&self.probe.ref_handle().path());
    let future = match timeout {
      | Some(timeout) => selection.ask_with_timeout(question, timeout),
      | None => selection.ask(question),
    };
    self.probe.expect_msg(&question);
    let sender = self.probe.last_message().sender().clone();
    if expect_pending {
      assert!(!future.is_completed(), "the target is holding its reply");
    }
    PendingAsk { future, sender, observed: AskResult::AwaitingReply }
  }

  fn start_resolve(&mut self, timeout: Timeout) -> Result {
    let path = self.target.path();
    self.start_identify(path, timeout)
  }

  fn start_resolve_missing(&mut self, timeout: Timeout) -> Result {
    let path = self.target.path().parent().with_child("missing-target");
    self.start_identify(path, timeout)
  }

  fn start_identify(&mut self, path: ActorPath, timeout: Timeout) -> Result {
    let future = self.system.actor_selection(&path).resolve_one(timeout);
    self.identify = Some(future);
    self.resolve_path = Some(path);
    self.resolution = match self.read {
      | Read::Wait => {
        let future = self.identify.as_ref().expect("resolve started");
        if future.is_completed() {
          let resolved = future.try_await_result(Duration::ZERO);
          self.resolution_of(resolved)
        } else {
          ResolveResult::IdentifyQueued
        }
      },
      | Read::Await => self.poll_identify("Resolve")?.unwrap_or(ResolveResult::IdentifyQueued),
    };
    Ok(())
  }

  /// Polls the resolution as the task that awaits it, and returns what a
  /// ready poll resolved to.
  fn poll_identify(&mut self, command: &str) -> Result<Option<ResolveResult>> {
    let wakes = self.wake.wakes();
    let waker = Waker::from(Arc::clone(&self.wake));
    let future = self.identify.as_mut().expect("resolve started");
    match Pin::new(future).poll(&mut Context::from_waker(&waker)) {
      | Poll::Pending if wakes == 0 => Ok(None),
      | Poll::Pending => {
        Err(io::Error::other(format!("{command}: the pending resolution woke its task {wakes} times")).into())
      },
      | Poll::Ready(resolved) => Ok(Some(self.resolution_of(resolved))),
    }
  }

  fn resolution_of(&self, resolved: result::Result<ActorRef, ResolveOneError>) -> ResolveResult {
    let expected_path = self.resolve_path.as_ref().expect("resolve path recorded");
    match resolved {
      | Ok(actor) if actor == self.target => ResolveResult::IdentifiedTarget,
      | Err(ResolveOneError::NotFound(not_found)) if not_found.path() == expected_path => ResolveResult::ActorNotFound,
      | other => panic!("unexpected resolution {other:?} of {expected_path}"),
    }
  }

  fn poll_resolve(&mut self) -> Result {
    self.resolution = match self.read {
      | Read::Wait => {
        let future = self.identify.as_ref().expect("resolve started");
        let expected_path = self.resolve_path.as_ref().expect("resolve path recorded");
        let error = future.try_await_result(Duration::ZERO).expect_err("zero caller wait must return ActorNotFound");
        assert_eq!(error.not_found().expect("an ActorNotFound").path(), expected_path);
        assert!(!future.is_completed(), "zero caller wait must leave Identify pending");
        ResolveResult::WaitLimitWithIdentifyQueued
      },
      | Read::Await => self.poll_identify("PollResolve")?.unwrap_or(ResolveResult::WaitLimitWithIdentifyQueued),
    };
    Ok(())
  }

  fn deliver_identify(&mut self, command: &str) -> Result {
    self.system.run_until_idle();
    self.resolution = match self.read {
      | Read::Wait => {
        let future = self.identify.as_ref().expect("resolve started");
        assert!(future.is_completed(), "{command} must complete the identification after run_until_idle");
        let resolved = future.try_await_result(Duration::ZERO);
        self.resolution_of(resolved)
      },
      | Read::Await => {
        let wakes = self.wake.wakes();
        if wakes != 1 {
          return Err(
            io::Error::other(format!(
              "{command}: the delivered Identify woke the awaiting task {wakes} times, not once"
            ))
            .into(),
          );
        }
        self.poll_identify(command)?.unwrap_or(self.resolution)
      },
    };
    Ok(())
  }
}

fn argument<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing trace argument {name}")))?;
  Ok(T::deserialize(value.clone())?)
}

fn trace_timeout(step: &dyn StepView) -> Result<Timeout> {
  Ok(Timeout::new(Duration::from_secs(argument(step, "seconds")?)))
}

fn trace_timeout_millis(step: &dyn StepView) -> Result<Timeout> {
  Ok(Timeout::new(Duration::from_millis(argument(step, "millis")?)))
}

impl ReplayDriver for SelectionAskDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["observed"], nondet: &["command"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" | "AdvanceClock" => {
        let _: u64 = argument(step, "seconds")?;
      },
      | "AskTimed" => self.timed = Some(self.start_ask("timed", Some(trace_timeout(step)?), true)),
      | "AskTimedShort" => self.timed = Some(self.start_ask("timed", Some(trace_timeout_millis(step)?), false)),
      | "AskUntimed" => self.untimed = Some(self.start_ask("untimed", None, true)),
      | "ReplyTimed" => {
        self.timed.as_mut().expect("timed ask started").reply(&self.probe, argument(step, "message")?)?
      },
      | "ReplyUntimed" => {
        self.untimed.as_mut().expect("untimed ask started").reply(&self.probe, argument(step, "message")?)?;
      },
      | "PollTimed" => self.timed.as_mut().expect("timed ask started").poll()?,
      | "ExpireTimed" => self.timed.as_mut().expect("timed ask started").expire()?,
      | "Resolve" => self.start_resolve(trace_timeout(step)?)?,
      | "ResolveMissing" => self.start_resolve_missing(trace_timeout(step)?)?,
      | "PollResolve" => self.poll_resolve()?,
      | "DeliverIdentify" => self.deliver_identify("DeliverIdentify")?,
      | other => return Err(io::Error::other(format!("unknown trace command {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionAskDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SelectionAskDriver> for Observation {
  fn from_driver(driver: &SelectionAskDriver) -> Result<Self> {
    let timed = driver.timed.as_ref();
    let untimed = driver.untimed.as_ref();
    Ok(Self {
      timed: timed.map_or(AskResult::NoAsk, |ask| ask.observed.clone()),
      untimed: untimed.map_or(AskResult::NoAsk, |ask| ask.observed.clone()),
      distinct_senders: timed.zip(untimed).is_some_and(|(left, right)| left.sender != right.sender),
      resolution: driver.resolution,
    })
  }
}

fn replay_named_run(run: &str, read: Read) {
  let driver = SelectionAskDriver::new(read);
  let config = TestRunner {
    test_name: run.to_owned(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_owned(),
      max_samples: Some(1),
      seed: "0x569".to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  if let Err(error) = outcome {
    panic!("{run} ({read:?}) failed: {error:#}");
  }
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn replies_across_clock_replacement() {
  replay_named_run("repliesAcrossClockReplacementTest", Read::Wait);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn identify_after_zero_wait() {
  replay_named_run("identifyAfterZeroWaitTest", Read::Wait);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn identify_after_a_pending_poll_wakes_the_awaiting_task() {
  replay_named_run("identifyAfterZeroWaitTest", Read::Await);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn timed_ask_deadline_expired() {
  replay_named_run("timedAskDeadlineExpiredTest", Read::Wait);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn resolve_missing_actor_not_found() {
  replay_named_run("resolveMissingActorNotFoundTest", Read::Wait);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn resolve_missing_awaited_actor_not_found() {
  replay_named_run("resolveMissingActorNotFoundTest", Read::Await);
}

/// The first command after which a trace differs from its model.
#[derive(Debug)]
struct Divergence {
  command: String,
  model: Observation,
  rust: Observation,
}

#[derive(Debug, Default)]
struct Watch {
  command: String,
  traces_started: usize,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

impl Watch {
  fn begin_step(&mut self, command: &str, starts_trace: bool) -> bool {
    if self.traces_started == 0 || starts_trace {
      self.traces_started += 1;
      self.trace_diverged = false;
    }
    if self.trace_diverged {
      return false;
    }
    self.command.clear();
    self.command.push_str(command);
    true
  }

  fn observe_state(&mut self, model: &Observation, rust: &Observation) {
    if !self.trace_diverged && model != rust {
      let command = self.command.clone();
      self.divergences.push(Divergence { command, model: model.clone(), rust: rust.clone() });
      self.trace_diverged = true;
    }
  }

  fn verdict(
    &self,
    mutant: &Mutant,
    expected_traces: Option<usize>,
    replay_result: Result,
  ) -> result::Result<(), String> {
    if let Err(error) = replay_result {
      return Err(format!(
        "{} ({}): expected a rejection after {} on the field it changes, got replay error `{error:#}`",
        mutant.name, mutant.run, mutant.at
      ));
    }
    if let Some(expected) = expected_traces {
      if self.traces_started < expected {
        return Err(format!(
          "{} ({}): expected at least {expected} traces, observed {} trace starts",
          mutant.name, mutant.run, self.traces_started
        ));
      }
    }
    if self.divergences.is_empty() {
      return Err(format!(
        "{} ({}): expected a rejection after {}, but all {} trace(s) matched the model",
        mutant.name, mutant.run, mutant.at, self.traces_started
      ));
    }
    let mut unexpected: Vec<String> = self
      .divergences
      .iter()
      .filter(|divergence| !(divergence.command == mutant.at && (mutant.differs)(&divergence.model, &divergence.rust)))
      .map(|divergence| format!("{divergence:?}"))
      .collect();
    if unexpected.is_empty() {
      return Ok(());
    }
    unexpected.sort();
    Err(format!(
      "{} ({}): expected every failing trace to diverge after {} on the field it changes, but {}/{} failing trace(s) did not (first sorted mismatch {})",
      mutant.name,
      mutant.run,
      mutant.at,
      unexpected.len(),
      self.divergences.len(),
      unexpected[0]
    ))
  }
}

/// [`SelectionAskDriver`] with each state compared through [`Watched`], which
/// keeps the first divergence of every failing trace so the verdict is
/// independent of trace replay order.
struct WatchedDriver {
  driver: SelectionAskDriver,
  watch: Rc<RefCell<Watch>>,
}

/// A state of the replay. The runner compares the model's state, which has
/// no watch, with the replay's.
#[derive(Debug)]
struct Watched {
  observation: Option<Observation>,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observation::deserialize(deserializer).map(|observation| Self { observation: Some(observation), watch: None })
  }
}

impl PartialEq for Watched {
  fn eq(&self, other: &Self) -> bool {
    let (model, rust) = if self.watch.is_some() { (other, self) } else { (self, other) };
    if let (Some(model_obs), Some(rust_obs), Some(watch)) = (&model.observation, &rust.observation, rust.watch.as_ref())
    {
      watch.borrow_mut().observe_state(model_obs, rust_obs);
    }
    true
  }
}

impl ReplayDriver for WatchedDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    <SelectionAskDriver as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let starts_trace = step.action_taken() == "Init";
    let should_run = self.watch.borrow_mut().begin_step(step.action_taken(), starts_trace);
    if should_run {
      ReplayDriver::step(&mut self.driver, step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchedDriver {
  type State = Watched;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WatchedDriver> for Watched {
  fn from_driver(driver: &WatchedDriver) -> Result<Self> {
    if driver.watch.borrow().trace_diverged {
      return Ok(Self { observation: None, watch: Some(Rc::clone(&driver.watch)) });
    }
    Ok(Self { observation: Some(Observation::from_driver(&driver.driver)?), watch: Some(Rc::clone(&driver.watch)) })
  }
}

/// `source` without the `.expect(...)` of its runs: a mutant breaks what the
/// runs expect, and `quint test` writes no trace for a run that fails.
fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let mut end = rest.len();
    for (offset, ch) in rest[at..].char_indices() {
      match ch {
        | '(' => depth += 1,
        | ')' => {
          depth -= 1;
          if depth == 0 {
            end = at + offset + 1;
            break;
          }
        },
        | _ => {},
      }
    }
    rest = &rest[end..];
  }
  kept.push_str(rest);
  kept
}

struct Mutant {
  name: &'static str,
  /// One-place changes of the spec; the last ones cut the run after the
  /// command the mutant changes, where the rest of the run is not enabled.
  edits: &'static [(&'static str, &'static str)],
  run: &'static str,
  at: &'static str,
  differs: fn(&Observation, &Observation) -> bool,
}

const SPEC: &str = "../kernel/specs/interface/actor_selection_ask_contract.qnt";

const MUTANTS: [Mutant; 4] = [
  // Both asks report the same sender.
  Mutant {
    name: "shared-sender",
    edits: &[(
      "{ ...observed, untimed: AwaitingReply, distinctSenders: observed.timed != NoAsk }",
      "{ ...observed, untimed: AwaitingReply, distinctSenders: false }",
    )],
    run: "repliesAcrossClockReplacementTest",
    at: "AskUntimed",
    differs: |model, rust| model.distinct_senders != rust.distinct_senders,
  },
  // Replacing the clock with one past the timeout expires the timed ask.
  Mutant {
    name: "clock-expires-the-ask",
    edits: &[
      ("record(PollTimed, { ...observed, timed: WaitLimit })", "record(PollTimed, { ...observed, timed: DeadlineExpired })"),
      (
        "    .then(replyTimed)\n    .expect(invariant and observed.distinctSenders and observed.timed == Reply(TimedReply))",
        "",
      ),
    ],
    run: "repliesAcrossClockReplacementTest",
    at: "PollTimed",
    differs: |model, rust| model.timed != rust.timed,
  },
  // A zero caller wait resolves the selection before Identify is delivered.
  Mutant {
    name: "resolved-before-identify",
    edits: &[
      (
        "record(PollResolve, { ...observed, resolution: WaitLimitWithIdentifyQueued })",
        "record(PollResolve, { ...observed, resolution: IdentifiedTarget })",
      ),
      ("    .then(deliverIdentify)\n    .expect(invariant and observed.resolution == IdentifiedTarget)", ""),
    ],
    run: "identifyAfterZeroWaitTest",
    at: "PollResolve",
    differs: |model, rust| model.resolution != rust.resolution,
  },
  // The Identify of a missing path waits for a drive of the system (#1748).
  Mutant {
    name: "missing-identify-queued",
    edits: &[(
      "command' = ResolveMissing({ seconds: AskTimeout }),\n    observed' = { ...observed, resolution: ActorNotFound },",
      "command' = ResolveMissing({ seconds: AskTimeout }),\n    observed' = { ...observed, resolution: IdentifyQueued },",
    )],
    run: "resolveMissingActorNotFoundTest",
    at: "ResolveMissing",
    differs: |model, rust| model.resolution != rust.resolution,
  },
];

struct TempDir {
  path: PathBuf,
}

impl TempDir {
  fn new(prefix: &str) -> Self {
    Self::new_in(&env::temp_dir(), prefix)
  }

  fn new_in(base: &Path, prefix: &str) -> Self {
    Self { path: reserve_temp_dir_in(base, prefix) }
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

fn reserve_temp_dir_in(base: &Path, prefix: &str) -> PathBuf {
  let pid = process::id();
  let mut attempt = 0_u32;
  loop {
    let dir = base.join(format!("{prefix}-{pid}-{attempt}"));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

/// Replays the run of `mutant`, reading the resolution as `read` does, and
/// returns the deterministic negative-control verdict across all replayed
/// traces.
fn replay_mutant(mutant: &Mutant, read: Read) -> result::Result<(), String> {
  let mut source = fs::read_to_string(SPEC).expect("read the spec");
  for (from, to) in mutant.edits {
    assert_eq!(source.matches(from).count(), 1, "the {} mutation names one place in the spec", mutant.name);
    source = source.replacen(from, to, 1);
  }
  let dir = TempDir::new(&format!("fraktor-selection-ask-mutant-{}", mutant.name));
  let spec = dir.path().join("actor_selection_ask_contract.qnt");
  fs::write(&spec, without_expects(&source)).expect("write the mutant");
  let config = runner::Config {
    test_name: format!("{} {} ({read:?})", mutant.run, mutant.name),
    gen_config: runner::TestConfig {
      spec: spec.to_str().expect("a UTF-8 temporary path").to_string(),
      main: None,
      test: mutant.run.to_string(),
      max_samples: Some(1),
      seed: "0x569".to_string(),
    },
  };
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = WatchedDriver { driver: SelectionAskDriver::new(read), watch: Rc::clone(&watch) };
  let entry_id = format!("actor_selection_ask_contract/mutant/{}", mutant.name);
  let result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
  } else {
    run_test(driver, config)
  };
  let verdict = watch.borrow().verdict(mutant, Some(1), result);
  verdict.map_err(|failure| format!("{failure} ({read:?})"))
}

#[test]
fn watch_verdict_rejects_partial_trace_match_regardless_of_order() {
  let base = Observation {
    timed: AskResult::NoAsk,
    untimed: AskResult::NoAsk,
    distinct_senders: false,
    resolution: ResolveResult::NoResolve,
  };
  let matching_model = Observation { distinct_senders: true, ..base.clone() };
  let wrong_diff_model = Observation { resolution: ResolveResult::IdentifyQueued, ..base.clone() };
  let matching_trace: &[(&str, &Observation, &Observation)] =
    &[("Init", &base, &base), ("AskUntimed", &matching_model, &base)];
  let wrong_diff_trace: &[(&str, &Observation, &Observation)] =
    &[("Init", &base, &base), ("AskUntimed", &wrong_diff_model, &base)];
  let run_traces = |traces: &[&[(&str, &Observation, &Observation)]]| {
    let watch = Rc::new(RefCell::new(Watch::default()));
    for trace in traces {
      for (command, model, rust) in *trace {
        let starts_trace = *command == "Init";
        if watch.borrow_mut().begin_step(command, starts_trace) {
          let model_watched = Watched { observation: Some((*model).clone()), watch: None };
          let rust_watched = Watched { observation: Some((*rust).clone()), watch: Some(Rc::clone(&watch)) };
          assert!(model_watched == rust_watched);
        }
      }
    }
    let verdict = watch.borrow().verdict(&MUTANTS[0], Some(traces.len()), Ok(()));
    verdict
  };

  let matching_first = run_traces(&[matching_trace, wrong_diff_trace]);
  let wrong_first = run_traces(&[wrong_diff_trace, matching_trace]);

  assert!(matching_first.is_err(), "matching trace first must still reject partial mutant: {matching_first:?}");
  assert!(wrong_first.is_err(), "wrong-diff trace first must reject partial mutant: {wrong_first:?}");
  assert_eq!(matching_first, wrong_first, "verdict must be independent of trace order");
}

#[test]
fn watch_verdict_preserves_the_replay_error_cause() {
  let watch = Watch::default();
  let failure: Result = Err(
    io::Error::other("quint-shim: quint was terminated by signal 11 (SIGSEGV); stdout (0 bytes, last 0 shown): \"\"")
      .into(),
  );
  let verdict =
    watch.verdict(&MUTANTS[0], Some(1), failure.map_err(|error| error.context("Quint returned non-zero code.")));

  assert_eq!(
    verdict,
    Err(format!(
      "{} ({}): expected a rejection after {} on the field it changes, got replay error `Quint returned non-zero code.: quint-shim: quint was terminated by signal 11 (SIGSEGV); stdout (0 bytes, last 0 shown): \"\"`",
      MUTANTS[0].name, MUTANTS[0].run, MUTANTS[0].at
    ))
  );
}

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("fraktor-selection-ask-mutant-collision");
  let prefix = "fraktor-selection-ask-mutant-dup";
  let existing = sandbox.path().join(format!("{prefix}-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempDir::new_in(sandbox.path(), prefix);
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn the_selection_rejects_each_mutant_at_the_command_it_changes() {
  let failures: Vec<String> = [Read::Wait, Read::Await]
    .into_iter()
    .flat_map(|read| MUTANTS.iter().map(move |mutant| (mutant, read)))
    .filter_map(|(mutant, read)| replay_mutant(mutant, read).err())
    .collect();
  assert!(failures.is_empty(), "the selection does not reject these mutants as named:\n{}", failures.join("\n"));
}
