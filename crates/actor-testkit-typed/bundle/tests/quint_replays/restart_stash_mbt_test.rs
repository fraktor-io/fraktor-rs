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

//! Replays `restart_stash_contract.qnt` on a supervised actor in a running system.
//!
//! The replay drives the system on its own thread and stops only when nothing
//! is left to run, so it sees what each action did without waiting. The clock
//! is manual: the backoff ends only in `restart` and `restartStopped`. The
//! messages that wait in the stash cannot be seen from outside; the
//! `restart` that hands them out shows them.
//!
//! A second replay leaves the same walks to the threads of a dispatcher and to a
//! real scheduler, so a message or a timer that starts no run shows there.

use std::{io, time::Duration};

use fraktor_actor_typed_kernel::behavior::SupervisorStrategy;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{
  restart_stash_actor::{Begin, Cause, Event, Input, Kind, Sent, SharedRecord, VirtualRun, BACKOFF},
  walks::{Divergence, Recorder, Walks, SEED},
  worker_system::WorkerSystem,
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/restart_stash_contract.qnt";
const SAMPLES: usize = 200;
const STEPS: usize = 8;
/// The backoff of `ThreadedRun`, which waits for it.
const SHORT_BACKOFF: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Place {
  Handled,
  Unhandled,
  Dead,
}

/// Where a message ended, as the spec lists it.
#[derive(Deserialize)]
struct End {
  id: i64,
  at: Place,
}

/// The `Observation` of the spec.
#[derive(Deserialize)]
struct Observation {
  ends: Vec<End>,
  signals: Vec<Sent>,
  starts: i64,
  stopped: bool,
  cause: Cause,
}

impl From<Observation> for Observed {
  /// Reads `ends` as one list for each place.
  fn from(observation: Observation) -> Self {
    let Observation { ends, signals, starts, stopped, cause } = observation;
    let ended_at = |place| ends.iter().filter(|end| end.at == place).map(|end| end.id).collect();
    Self {
      handled: ended_at(Place::Handled),
      unhandled: ended_at(Place::Unhandled),
      dead: ended_at(Place::Dead),
      signals,
      starts,
      stopped,
      cause,
    }
  }
}

/// What the actor and its system show, and the `Observation` of the spec says.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Observation")]
pub(crate) struct Observed {
  handled: Vec<i64>,
  unhandled: Vec<i64>,
  dead: Vec<i64>,
  signals: Vec<Sent>,
  starts: i64,
  stopped: bool,
  cause: Cause,
}

impl FromIterator<Event> for Observed {
  fn from_iter<I: IntoIterator<Item = Event>>(events: I) -> Self {
    let mut observed = Self::default();
    for event in events {
      match event {
        | Event::Started => observed.starts += 1,
        | Event::Handled(id) => observed.handled.push(id),
        | Event::Unhandled(id) => observed.unhandled.push(id),
        | Event::Dead(id) => observed.dead.push(id),
        | Event::Signalled(sent) => observed.signals.push(sent),
        | Event::Ended(cause) => {
          observed.stopped = true;
          observed.cause = cause;
        },
      }
    }
    observed
  }
}

/// The value that a step picked for `name`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

fn restarts_after(backoff: Duration) -> SupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0).into()
}

/// A system in which one walk takes place.
trait Run {
  fn start() -> Self;

  /// Sends a message, and returns when nothing is left to run.
  fn tell(&mut self, kind: Kind) -> Result;

  /// Lets the backoff end, and returns when nothing is left to run.
  fn restart(&mut self, begin: Begin) -> Result;

  fn events(&self) -> Vec<Event>;
}

impl Run for VirtualRun {
  fn start() -> Self {
    Self::start(restarts_after(BACKOFF))
  }

  fn tell(&mut self, kind: Kind) -> Result {
    self.tell(kind);
    Ok(())
  }

  fn restart(&mut self, begin: Begin) -> Result {
    Self::restart(self, begin);
    Ok(())
  }

  fn events(&self) -> Vec<Event> {
    self.events()
  }
}

/// Worker threads run the actors, and the thread of the scheduler ends the
/// backoff. The test only sends the messages and waits.
struct ThreadedRun {
  workers: WorkerSystem<Input>,
  record: SharedRecord,
  sent: i64,
}

impl Run for ThreadedRun {
  fn start() -> Self {
    let mut shared = None;
    let workers = WorkerSystem::start("RestartStashThreads", |pool| {
      shared.insert(SharedRecord::new(restarts_after(SHORT_BACKOFF), Some(pool.clone()))).parent()
    });
    let record = shared.expect("the guardian has its record");
    record.listen(workers.system().classic());
    Self { workers, record, sent: 0 }
  }

  fn tell(&mut self, kind: Kind) -> Result {
    self.sent += 1;
    self.workers.system().tell(Input::new(self.sent, kind));
    self.workers.wait_for_rest()
  }

  fn restart(&mut self, begin: Begin) -> Result {
    let starts = self.record.begins_next_as(begin);
    self.workers.release_held_run()?;
    if !self.record.wait_for_start_after(starts, WorkerSystem::<Input>::limit()) {
      return Err(io::Error::other("the end of the backoff started no actor").into());
    }
    self.workers.wait_for_rest()
  }

  fn events(&self) -> Vec<Event> {
    self.record.events()
  }
}

struct RestartStash<R>(Option<R>);

impl<R: Run> ReplayDriver for RestartStash<R> {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      // The last walk's system ends before the next one starts.
      self.0 = None;
      self.0 = Some(R::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match action {
      | "tellWork" => run.tell(Kind::Work),
      | "tellBecome" => run.tell(Kind::Become),
      | "tellDecline" => run.tell(Kind::Decline),
      | "tellStop" => run.tell(Kind::Stop),
      | "tellFail" => run.tell(Kind::Fail),
      | "tellEscape" => run.tell(Kind::Escape),
      | "tellNested" => run.tell(Kind::Nested),
      | "tellUntidy" => run.tell(Kind::Untidy),
      | "tellDeep" => run.tell(Kind::Deep),
      | "tellGuarded" => run.tell(Kind::Guarded),
      | "tellReplace" => run.tell(Kind::Replace),
      | "tellEarlier" => run.tell(Kind::Earlier),
      | "tellLater" => run.tell(Kind::Later),
      | "restart" => run.restart(Begin::Runs),
      | "restartStopped" => run.restart(Begin::StartsStopped),
      | "mutantTell" => run.tell(pick(step, "kindOfMutant")?),
      | "mutantRestart" => run.restart(pick(step, "beginOfMutant")?),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl<R: Run> Driver for RestartStash<R> {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "contract", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl<R: Run> State<RestartStash<R>> for Observed {
  fn from_driver(driver: &RestartStash<R>) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(run.events().into_iter().collect())
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay<R: Run>(step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(RestartStash::<R>(None));
  let config = Config {
    test_name: format!("restart_stash {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

/// The actor follows the walks, which take every action.
fn matches<R: Run>() {
  let walks = replay::<R>("walk");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected = [
    "init",
    "restart",
    "restartStopped",
    "tellBecome",
    "tellDecline",
    "tellDeep",
    "tellEarlier",
    "tellEscape",
    "tellFail",
    "tellGuarded",
    "tellLater",
    "tellNested",
    "tellReplace",
    "tellStop",
    "tellUntidy",
    "tellWork",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_matches_quint_spec() {
  matches::<VirtualRun>();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_matches_quint_spec_on_threads() {
  matches::<ThreadedRun>();
}

/// Each broken rule must part from the actor, and only where that rule shows.
fn rejects_each_mutant<R: Run>() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let expected: [(&str, &[Way]); 12] = [
    // Only the actor sends the rest of the stash to the dead letters.
    ("DropsTheRest", &[("mutantRestart", &["dead"])]),
    // Only the actor publishes the message that it leaves unhandled.
    ("SilentUnhandled", &[("mutantRestart", &["unhandled"])]),
    // Only the actor sends `PostStop` to the behavior that failed.
    ("ForgetsTheFailedBehavior", &[("mutantRestart", &["signals"])]),
    // The model sends the signal to the behavior of the innermost unstash.
    ("SignalsTheInnermost", &[("mutantTell", &["signals"]), ("mutantRestart", &["signals"])]),
    // Only the actor restarts after a failure inside its own unstash. In a
    // restart both give up, and the model shows the parent a text.
    ("LosesTheType", &[("mutantTell", &["cause", "signals", "stopped"]), ("mutantRestart", &["cause"])]),
    // Only the model restarts after a failure two unstashes deep.
    (
      "SeesEveryLayer",
      &[("mutantTell", &["cause", "signals", "stopped"]), ("mutantRestart", &["cause", "signals", "stopped"])],
    ),
    // The model shows the parent the layer of a single unstash.
    ("KeepsTheLayer", &[("mutantRestart", &["cause"])]),
    // The supervisor of the model sends `PreRestart` through itself, and handles
    // its failure with a second one.
    ("SignalsThroughItself", &[("mutantTell", &["signals"])]),
    // The signal of the model passes the interceptor and the second supervisor,
    // which starts the behavior again when it fails at the signal (#3994).
    ("SignalsFromOutside", &[("mutantTell", &["signals"]), ("mutantTell", &["signals", "starts"])]),
    // The guard of the model signals the behavior that the outer unstash runs (#4063).
    ("MissesTheUnstash", &[("mutantTell", &["signals"]), ("mutantRestart", &["signals"])]),
    // `PostStop` of the model goes to a behavior whose failure is gone (#4063).
    ("SignalsTheReplaced", &[("mutantTell", &["signals"])]),
    // The model signals the behavior of the failure that was not handed on (#4063).
    ("SignalsTheOther", &[("mutantTell", &["signals"])]),
  ];
  for (mutant, ways) in expected {
    let found = replay::<R>(&format!("mutantStep{mutant}")).divergences;
    let named = |way: &Way| -> Divergence { (way.0.to_owned(), way.1.iter().map(|&field| field.to_owned()).collect()) };
    assert_eq!(found, ways.iter().map(named).collect(), "`{mutant}` differs where its broken rule shows");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_rejects_each_mutant() {
  rejects_each_mutant::<VirtualRun>();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_rejects_each_mutant_on_threads() {
  rejects_each_mutant::<ThreadedRun>();
}
