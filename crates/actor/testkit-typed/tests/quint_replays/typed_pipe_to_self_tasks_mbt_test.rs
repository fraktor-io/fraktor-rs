// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor/typed/specs/impl/typed_pipe_to_self_tasks_impl.qnt`
//! through `quint-connect` against `ActorContext::pipe_to_self` and its
//! per-future `DetachedFuture` dispatcher tasks (#2684).

use std::{
  collections::{BTreeSet, VecDeque},
  fs,
  future::Future,
  io,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorSystemOps,
  behavior::Behaviors,
  context::{ActorContext, PipedFailure},
  props::Props,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestKitSettings;
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/impl/typed_pipe_to_self_tasks_impl.qnt";
const BOUNDARY_SPEC: &str = "../typed/specs/boundary/typed_pipe_to_self_tasks_boundary.qnt";
const STEPS: usize = 8;
const TASK_DISPATCHER: &str = "pipe-tasks-dispatcher";

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  polls: i64,
  live: i64,
  handled: Vec<String>,
  #[serde(rename = "mapRuns")]
  map_runs: i64,
}

/// Controllable dispatcher executor: queues tasks for deterministic stepping
/// and refuses the next `refuse_remaining` submissions when armed.
#[derive(Clone, Default)]
struct ControllableRuns {
  queue: Arc<Mutex<VecDeque<Runnable>>>,
  refuse_remaining: Arc<AtomicUsize>,
  auto_run: Arc<AtomicBool>,
}

impl ControllableRuns {
  fn drain(&self) {
    loop {
      let next = self.queue.lock().expect("runs lock").pop_front();
      let Some(task) = next else { break };
      task.run();
    }
  }

  fn arm_refusal(&self, count: usize) {
    self.refuse_remaining.store(count, Ordering::SeqCst);
  }

  fn enable_auto_run(&self) {
    self.refuse_remaining.store(0, Ordering::SeqCst);
    self.auto_run.store(true, Ordering::SeqCst);
    self.drain();
  }
}

impl DispatcherExecutor for ControllableRuns {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    if self.refuse_remaining.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(task));
    }
    if self.auto_run.load(Ordering::SeqCst) {
      task.run();
      return Ok(());
    }
    self.queue.lock().expect("runs lock").push_back(task);
    Ok(())
  }

  fn shutdown(&self) {
    self.enable_auto_run();
  }
}

impl DispatcherExecutorFactory for ControllableRuns {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

#[derive(Default)]
struct Source {
  ready: Mutex<Option<&'static str>>,
  wake_during_poll: AtomicBool,
  waker: Mutex<Option<Waker>>,
}

impl Source {
  fn wake_keep(&self) {
    let waker = self.waker.lock().expect("source lock").clone();
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn take_waker(&self) -> Option<Waker> {
    self.waker.lock().expect("source lock").take()
  }
}

#[derive(Default)]
struct Shared {
  polls: AtomicI64,
  live: AtomicI64,
  map_runs: AtomicI64,
  handled: Mutex<Vec<String>>,
}

struct TrackedFuture {
  shared: Arc<Shared>,
  source: Arc<Source>,
}

impl TrackedFuture {
  fn new(shared: &Arc<Shared>, source: Arc<Source>) -> Self {
    shared.live.fetch_add(1, Ordering::SeqCst);
    Self { shared: Arc::clone(shared), source }
  }
}

impl Future for TrackedFuture {
  type Output = Result<&'static str, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    self.shared.polls.fetch_add(1, Ordering::SeqCst);
    if self.source.wake_during_poll.swap(false, Ordering::SeqCst) {
      context.waker().wake_by_ref();
      return Poll::Pending;
    }
    if let Some(value) = self.source.ready.lock().expect("source lock").take() {
      return Poll::Ready(Ok(value));
    }
    let previous = self.source.waker.lock().expect("source lock").replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for TrackedFuture {
  fn drop(&mut self) {
    self.shared.live.fetch_sub(1, Ordering::SeqCst);
  }
}

#[derive(Clone)]
enum Cmd {
  Pipe(Arc<Source>),
  Mapped(&'static str),
}

struct Run {
  spec: FraktorSpec,
  runs: ControllableRuns,
  actor: ActorRef<Cmd>,
  shared: Arc<Shared>,
  source: Option<Arc<Source>>,
}

impl Run {
  fn start() -> Self {
    let runs = ControllableRuns::default();
    let dispatchers =
      Dispatchers::with_defaults().with_executor(TASK_DISPATCHER, Arc::new(runs.clone()), Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut spec = FraktorSpec::with_setup("PipeTasksReplay", setup);
    let shared = Arc::new(Shared::default());
    let on_msg = Arc::clone(&shared);
    let actor = spec
      .system_mut()
      .spawn(
        Behaviors::receive(move |ctx: &mut dyn ActorContext<Cmd>, cmd: Cmd| {
          match cmd {
            | Cmd::Pipe(source) => {
              let mapping = Arc::clone(&on_msg);
              ctx.pipe_to_self(TrackedFuture::new(&on_msg, source), move |res| {
                mapping.map_runs.fetch_add(1, Ordering::SeqCst);
                match res {
                  | Ok(label) => Cmd::Mapped(label),
                  | Err(PipedFailure::Panicked(_)) => Cmd::Mapped("refused"),
                  | Err(PipedFailure::Failed(())) => Cmd::Mapped("ko"),
                }
              });
            },
            | Cmd::Mapped(label) => {
              on_msg.handled.lock().expect("handled lock").push(label.to_owned());
            },
          }
          Behaviors::same()
        }),
        "pipe-tasks",
        &Props::empty().with_dispatcher_from_config(TASK_DISPATCHER),
      )
      .expect("pipe-tasks actor spawns");
    let mut run = Self { spec, runs, actor, shared, source: None };
    run.settle();
    run
  }

  fn settle(&mut self) {
    for _ in 0..32 {
      self.runs.drain();
      self.spec.system_mut().run_until_idle();
      if self.runs.queue.lock().expect("runs lock").is_empty() {
        break;
      }
    }
  }

  fn wait_settled(&mut self, mut cond: impl FnMut(&Shared) -> bool, what: &str) {
    let deadline = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(5));
    loop {
      self.settle();
      if cond(&self.shared) {
        return;
      }
      assert!(Instant::now() < deadline, "timed out waiting for {what}");
      thread::yield_now();
    }
  }

  fn snapshot(&self) -> Observed {
    Observed {
      polls: self.shared.polls.load(Ordering::SeqCst),
      live: self.shared.live.load(Ordering::SeqCst),
      handled: self.shared.handled.lock().expect("handled lock").clone(),
      map_runs: self.shared.map_runs.load(Ordering::SeqCst),
    }
  }
}

impl Drop for Run {
  fn drop(&mut self) {
    self.source.take();
    self.runs.enable_auto_run();
  }
}

#[derive(Default)]
struct TasksDriver(Option<Run>);

impl ReplayDriver for TasksDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "Init" || action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("walk must start with init"))?;
    match action {
      | "PipePending" => {
        let source = Arc::new(Source::default());
        run.actor.tell(Cmd::Pipe(Arc::clone(&source)));
        run.settle();
        run.source = Some(source);
      },
      | "WakeSpurious" => {
        let source = run.source.as_ref().ok_or_else(|| io::Error::other("no pending source"))?;
        source.wake_keep();
        run.settle();
      },
      | "WakeTwice" => {
        let source = run.source.as_ref().ok_or_else(|| io::Error::other("no pending source"))?;
        // Two wakes before draining the controllable dispatcher must coalesce into 1 poll.
        source.wake_keep();
        source.wake_keep();
        run.settle();
      },
      | "Complete" => {
        let source = run.source.take().ok_or_else(|| io::Error::other("no pending source"))?;
        *source.ready.lock().expect("source lock") = Some("ok");
        if let Some(waker) = source.take_waker() {
          waker.wake();
        }
        run.settle();
      },
      | "CompleteReentrant" => {
        let source = run.source.take().ok_or_else(|| io::Error::other("no pending source"))?;
        source.wake_during_poll.store(true, Ordering::SeqCst);
        *source.ready.lock().expect("source lock") = Some("ok");
        if let Some(waker) = source.take_waker() {
          waker.wake();
        }
        run.settle();
      },
      | "DropSource" => {
        let source = run.source.take().ok_or_else(|| io::Error::other("no pending source"))?;
        drop(source.take_waker());
        drop(source);
        run.wait_settled(|shared| shared.live.load(Ordering::SeqCst) == 0, "detoured drop of abandoned future");
      },
      | "RefusePoll" => {
        let source = run.source.take().ok_or_else(|| io::Error::other("no pending source"))?;
        let before = run.shared.handled.lock().expect("handled lock").len();
        // Dispatcher retries once on rejection (`Dispatcher.scala:103-118`), so
        // 2 refusals fail the poll task while letting AdaptMessage deliver.
        run.runs.arm_refusal(2);
        let waker = source.take_waker().ok_or_else(|| io::Error::other("missing waker"))?;
        let joined = thread::spawn(move || waker.wake()).join();
        assert!(joined.is_ok(), "refused poll must not panic the waking thread");
        run.wait_settled(
          |shared| {
            shared.handled.lock().expect("handled lock").len() == before + 1 && shared.live.load(Ordering::SeqCst) == 0
          },
          "detoured refusal delivery",
        );
      },
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TasksDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<TasksDriver> for Observed {
  fn from_driver(driver: &TasksDriver) -> QuintResult<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("walk must start with init"))?;
    Ok(run.snapshot())
  }
}

fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(TasksDriver::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("typed_pipe_to_self_tasks {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("typed_pipe_to_self_tasks {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

/// Strips `.expect(...)` lines and relaxes `invariant contractKept =` to
/// `val contractKept =` so negative-control runs generate traces that break
/// each rule for the real implementation to reject (`docs/design/spec-kind.md` §4.3).
fn without_expects(source: &str) -> String {
  let mut out = String::new();
  for line in source.lines() {
    if line.trim_start().starts_with(".expect(") {
      continue;
    }
    out.push_str(&line.replace("invariant contractKept =", "val contractKept ="));
    out.push('\n');
  }
  out
}

fn replay_mutant(run: &str) -> Walks {
  let source = fs::read_to_string(SPEC).expect("read impl spec");
  let temp = TempDir::new().expect("tempdir created");
  let boundary_dir = temp.path().join("boundary");
  let impl_dir = temp.path().join("impl");
  fs::create_dir_all(&boundary_dir).expect("boundary dir");
  fs::create_dir_all(&impl_dir).expect("impl dir");
  fs::copy(BOUNDARY_SPEC, boundary_dir.join("typed_pipe_to_self_tasks_boundary.qnt")).expect("copy boundary spec");
  let target = impl_dir.join("typed_pipe_to_self_tasks_impl.qnt");
  fs::write(&target, without_expects(&source)).expect("write relaxed impl spec");
  let (recorder, walks) = Recorder::over(TasksDriver::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("typed_pipe_to_self_tasks {run}"),
          gen_config: TestConfig {
            spec: target.to_str().expect("UTF-8 temp path").to_string(),
            main: None,
            test: run.to_string(),
            max_samples: Some(1),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("typed_pipe_to_self_tasks {run}"),
          gen_config: TestConfig {
            spec: target.to_str().expect("UTF-8 temp path").to_string(),
            main: None,
            test: run.to_string(),
            max_samples: Some(1),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_pipe_to_self_tasks_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "pipe_to_self tasks diverged at {:?}", walks.divergences);
  let expected =
    ["Complete", "CompleteReentrant", "DropSource", "Init", "PipePending", "RefusePoll", "WakeSpurious", "WakeTwice"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "walks must cover every task action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_pipe_to_self_tasks_rejects_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);
  let expected: [(&str, &[Way]); 5] = [
    ("brokenLosesWakeDuringPollTest", &[("CompleteReentrant", &["handled", "live", "mapRuns", "polls"])]),
    ("brokenPollsOnEveryWakeTest", &[("WakeTwice", &["polls"])]),
    ("brokenKeepsDoneFutureTest", &[("Complete", &["live"])]),
    ("brokenSwallowsRefusalTest", &[("RefusePoll", &["handled", "live", "mapRuns"])]),
    ("brokenKeepsAbandonedFutureTest", &[("DropSource", &["live"])]),
  ];
  for (run, ways) in expected {
    let found = replay_mutant(run).divergences;
    let all: BTreeSet<Divergence> = ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()))
      .collect();
    assert_eq!(found, all, "`{run}` must diverge where its broken rule shows");
  }
}
