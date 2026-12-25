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

//! Replays `child_end_signal.qnt` on a parent and its child in a running system.
//!
//! The parent watches the child in the turn that spawns it and reports the
//! signals it gets. `Virtual` has a manual clock, and the replay delivers the
//! messages: the backoff ends only in `restartWorks` and `restartFails`.
//! `Threaded` runs on the threads of a dispatcher with the real clock, and the
//! replay only waits, so a mailbox that nobody schedules stops it.

use std::{
  collections::BTreeSet,
  io,
  result::Result as StdResult,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, MutexGuard,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/child_end_signal_contract.qnt";
const STEPS: usize = 6;
const BACKOFF: Duration = Duration::from_millis(100);
/// The backoff of `Threaded`, which waits for it.
const SHORT_BACKOFF: Duration = Duration::from_millis(10);
/// Longer than a walk: the count of the restarts is never reset.
const RESET: Duration = Duration::from_secs(60);

/// Fields of the spec's state that the parent shows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  heard: Vec<String>,
}

/// What the setup or a message makes the child do.
#[derive(Clone, Copy, Debug, Default)]
enum Outcome {
  #[default]
  Work,
  Stop,
  Fail,
  FailOtherwise,
}

impl Outcome {
  fn answer(self, works: impl FnOnce() -> Behavior<Self>) -> StdResult<Behavior<Self>, ActorError> {
    match self {
      | Self::Work => Ok(works()),
      | Self::Stop => Ok(Behaviors::stopped()),
      | Self::Fail => Err(ActorError::from(TestException::new("fails"))),
      | Self::FailOtherwise => Err(ActorError::custom("a failure the strategy does not name")),
    }
  }
}

#[derive(Default)]
struct Record {
  observed: Observed,
  /// What the next setup does.
  setup: Outcome,
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  fn child(&self, strategy: &str) -> Behavior<Outcome> {
    let record = self.clone();
    let child = Behaviors::try_setup(move |_ctx| {
      let outcome = record.lock().setup;
      outcome.answer(|| Behaviors::try_receive(|_ctx, outcome: Outcome| outcome.answer(Behaviors::same)))
    });
    supervised(child, strategy, BACKOFF)
  }
}

/// Puts `child` under the strategy that the action `init` of the spec chooses.
fn supervised(child: Behavior<Outcome>, init: &str, backoff: Duration) -> Behavior<Outcome> {
  let strategy: SupervisorStrategy = match init {
    | "initUnsupervised" => return child,
    | "initResume" => SupervisorStrategy::resume(),
    | "initRestart" => SupervisorStrategy::restart().with_limit(1, RESET).into(),
    | "initBackoff" => SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0)
      .with_max_restarts(1)
      .with_reset_backoff_after(RESET)
      .into(),
    // `initStop` and the mutants, which are about this strategy.
    | _ => SupervisorStrategy::stop(),
  };
  child.on_failure::<TestException>(strategy)
}

/// Spawns and watches `child` on its first message, hands every message on to
/// it, and reports the signals to `heard`.
fn parent(child: Behavior<Outcome>, heard: impl Fn(&str) + Clone + Send + Sync + 'static) -> Behavior<Outcome> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Outcome>, _first: Outcome| {
    let child = ctx.spawn(child.clone(), "child");
    ctx.watch(&child);
    let heard = heard.clone();
    Behaviors::receive_with_signal(
      move |_ctx, outcome: Outcome| {
        child.tell(outcome);
        Behaviors::same()
      },
      move |_ctx, signal: &Signal| {
        match signal {
          | Signal::Terminated(_) => heard("Terminated"),
          | Signal::ChildFailed(_) => heard("ChildFailed"),
          | _ => return Behaviors::unhandled(),
        }
        Behaviors::same()
      },
    )
  })
}

/// A parent and its child in a system that takes the actions of the spec.
trait Family: Sized {
  /// Starts the parent for a child under the strategy of the action `init`.
  fn start(init: &str) -> Self;

  /// Tells the parent about the running child.
  fn tell(&mut self, outcome: Outcome) -> Result;

  fn start_child(&mut self, setup: Outcome) -> Result;

  /// Ends the backoff with a setup that does `setup`.
  fn restart_child(&mut self, setup: Outcome) -> Result;

  fn observed(&self) -> Observed;
}

struct Virtual {
  _kit: ActorTestKit,
  time: ManualTime,
  parent: ActorRef<Outcome>,
  record: SharedRecord,
}

impl Family for Virtual {
  fn start(strategy: &str) -> Self {
    let kit = ActorTestKit::with_setup("ChildEndReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = SharedRecord::default();
    let heard = record.clone();
    let hear = move |name: &str| heard.lock().observed.heard.push(name.to_owned());
    let parent = kit.spawn(parent(record.child(strategy), hear));
    Self { _kit: kit, time, parent, record }
  }

  fn tell(&mut self, outcome: Outcome) -> Result {
    self.parent.tell(outcome);
    self.time.time_passes(Duration::ZERO);
    Ok(())
  }

  fn start_child(&mut self, setup: Outcome) -> Result {
    self.record.lock().setup = setup;
    self.tell(Outcome::Work)?;
    // A backoff restart starts the child again with a setup that works.
    self.record.lock().setup = Outcome::Work;
    Ok(())
  }

  fn restart_child(&mut self, setup: Outcome) -> Result {
    self.record.lock().setup = setup;
    self.time.time_passes(BACKOFF);
    self.time.time_passes(Duration::ZERO);
    Ok(())
  }

  fn observed(&self) -> Observed {
    self.record.lock().observed.clone()
  }
}

/// Where the actors of [`Threaded`] come to rest.
#[derive(Debug, PartialEq, Eq)]
enum Rest {
  /// A setup of the child waits for its outcome.
  Starting,
  /// The child has started, or has handled [`Outcome::Work`].
  Running,
  /// The parent got a signal.
  Heard(String),
}

struct Threaded {
  init: String,
  /// Dropped before the system, which ends a setup that still waits.
  setups: Sender<Outcome>,
  rests: Receiver<Rest>,
  system: ActorSystem<Outcome>,
  observed: Observed,
}

impl Threaded {
  /// Waits for the threads of the system, which nothing here drives.
  fn rest(&mut self) -> Result<Rest> {
    let max = TestKitSettings::new().dilated(Duration::from_secs(10));
    let rest = self.rests.recv_timeout(max).map_err(|error| format!("the actors never came to rest: {error}"));
    let rest = rest.map_err(io::Error::other)?;
    if let Rest::Heard(name) = &rest {
      self.observed.heard.push(name.clone());
    }
    Ok(rest)
  }

  /// Lets the waiting setup do `setup`.
  fn set_up(&mut self, setup: Outcome) -> Result {
    self.setups.send(setup).map_err(io::Error::other)?;
    self.rest()?;
    Ok(())
  }
}

impl Family for Threaded {
  fn start(init: &str) -> Self {
    let (setups, outcomes) = mpsc::channel();
    let (sender, rests) = mpsc::channel();
    let (outcomes, started) = (Mutex::new(outcomes), sender.clone());
    let child = Behaviors::try_setup(move |_ctx| {
      // The replay may be gone when the last actor runs.
      drop(started.send(Rest::Starting));
      let outcome = outcomes.lock().expect("no panic holds the setups").recv().unwrap_or(Outcome::Stop);
      let running = started.clone();
      outcome.answer(move || {
        drop(running.send(Rest::Running));
        Behaviors::try_receive(move |_ctx, outcome: Outcome| {
          outcome.answer(|| {
            drop(running.send(Rest::Running));
            Behaviors::same()
          })
        })
      })
    });
    let hear = move |name: &str| drop(sender.send(Rest::Heard(name.to_owned())));
    let boundary = Arc::new(ChannelBoundary::new());
    let threads = boundary.default_dispatcher_executor_factory().expect("the standard boundary has threads");
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let guardian = parent(supervised(child, init, SHORT_BACKOFF), hear);
    let system = ActorSystem::with_setup(guardian, "ChildEndThreads", boundary, setup);
    Self { init: init.to_owned(), setups, rests, system, observed: Observed::default() }
  }

  fn tell(&mut self, outcome: Outcome) -> Result {
    self.system.tell(outcome);
    if self.init == "initResume" && matches!(outcome, Outcome::Fail) {
      // A child that resumes shows it only by its next message.
      self.system.tell(Outcome::Work);
    }
    if self.rest()? == Rest::Starting && self.init == "initRestart" {
      self.set_up(Outcome::Work)?;
    }
    Ok(())
  }

  fn start_child(&mut self, setup: Outcome) -> Result {
    self.system.tell(Outcome::Work);
    self.rest()?;
    self.set_up(setup)
  }

  fn restart_child(&mut self, setup: Outcome) -> Result {
    self.set_up(setup)
  }

  fn observed(&self) -> Observed {
    self.observed.clone()
  }
}

struct ChildEnd<F>(Option<F>);

impl<F: Family> ReplayDriver for ChildEnd<F> {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(F::start(action));
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "startWorks" => run.start_child(Outcome::Work),
      | "startStops" => run.start_child(Outcome::Stop),
      | "startFails" => run.start_child(Outcome::Fail),
      | "startFailsOtherwise" => run.start_child(Outcome::FailOtherwise),
      | "stopItself" => run.tell(Outcome::Stop),
      | "failHandled" => run.tell(Outcome::Fail),
      | "failOtherwise" => run.tell(Outcome::FailOtherwise),
      | "restartWorks" => run.restart_child(Outcome::Work),
      | "restartFails" => run.restart_child(Outcome::Fail),
      | "ended" => Ok(()),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl<F: Family> Driver for ChildEnd<F> {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl<F: Family> State<ChildEnd<F>> for Observed {
  fn from_driver(driver: &ChildEnd<F>) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.observed())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay<F: Family>(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ChildEnd::<F>(None));
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config { test_name: format!("child_end_signal {init}"), gen_config }),
        recorder,
      )
    } else {
      run_test(recorder, Config { test_name: format!("child_end_signal {init}"), gen_config })
    }
  };
  walks.finish(outcome)
}

/// The parent follows the walks of every strategy, which take every action.
fn matches<F: Family>() {
  // The actions that every strategy takes, and those of the restarts.
  let common = ["startWorks", "startStops", "startFails", "startFailsOtherwise", "stopItself", "failHandled"];
  for init in ["initUnsupervised", "initStop", "initResume", "initRestart", "initBackoff"] {
    let walks = replay::<F>(init);
    assert!(walks.divergences.is_empty(), "`{init}`: the parent diverges at {:?}", walks.divergences);
    let mut expected = BTreeSet::from(common.map(str::to_owned));
    expected.extend([init.to_owned(), "failOtherwise".to_owned(), "ended".to_owned()]);
    if init == "initBackoff" {
      expected.extend(["restartWorks".to_owned(), "restartFails".to_owned()]);
    }
    assert_eq!(walks.actions, expected, "`{init}`: the walks take every action");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_end_signal_matches_quint_spec() {
  matches::<Virtual>();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_end_signal_matches_quint_spec_on_threads() {
  matches::<Threaded>();
}

/// Each broken rule must part from the parent, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_end_signal_rejects_each_mutant() {
  let way = |action: &str| -> Divergence { (action.to_owned(), vec!["heard".to_owned()]) };
  // The model sends `ChildFailed` for the failed start that `stop` handled.
  let throws = BTreeSet::from([way("startFails")]);
  assert_eq!(replay::<Virtual>("initStartThrows").divergences, throws, "`initStartThrows`");
  assert_eq!(replay::<Threaded>("initStartThrows").divergences, throws, "`initStartThrows` on threads");
  // The model sends `Terminated` for the failures.
  let silent = BTreeSet::from(["startFailsOtherwise", "failHandled", "failOtherwise"].map(way));
  assert_eq!(replay::<Virtual>("initFailureIsSilent").divergences, silent, "`initFailureIsSilent`");
  assert_eq!(replay::<Threaded>("initFailureIsSilent").divergences, silent, "`initFailureIsSilent` on threads");
}
