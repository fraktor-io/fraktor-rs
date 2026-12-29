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

//! Replays `typed_behavior_misuse_contract.qnt` on a supervised actor in a running system (#3040).
//!
//! The first host cannot catch a panic, as a `no_std` one: a misuse that panicked would leave the run and
//! end the replay. The second host catches panics. On both, supervision has only the type of the
//! failure to go by. The replay drives the system on its own thread until nothing is left to run.

use std::{
  io, result,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, executor::ShardBoundary, message::Envelope};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{
    error::BehaviorProtocolError, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestError;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_behavior_misuse_contract.qnt";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
const HOSTS: [Host; 2] = [Host::WithoutCatcher, Host::Catching];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  Unspawned,
  Running,
  Stopped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Supervisor {
  #[default]
  Unsupervised,
  ResumesMisuse,
  RestartsMisuse,
  ResumesOther,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Cause {
  #[default]
  NoFailure,
  NotExecutable,
  DeferredNotStarted,
  TransformedTwice,
  UnstashedIntoUnhandled,
  OtherFailure,
}

impl Cause {
  fn of(error: &ActorError) -> Self {
    match error.downcast_ref::<BehaviorProtocolError>() {
      | Some(BehaviorProtocolError::NotExecutable { .. }) => Self::NotExecutable,
      | Some(BehaviorProtocolError::DeferredNotStarted { .. }) => Self::DeferredNotStarted,
      | Some(BehaviorProtocolError::TransformMessagesConflict { .. }) => Self::TransformedTwice,
      | Some(BehaviorProtocolError::UnhandledUnstashStart) => Self::UnstashedIntoUnhandled,
      | None if error.is::<TestError>() => Self::OtherFailure,
      | _ => panic!("the spec has no such failure: {error:?}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Actor {
  phase: Phase,
  supervisor: Supervisor,
  handled: usize,
  stashed: usize,
  failure: Cause,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Variables")]
struct Observed {
  #[serde(flatten)]
  actor: Actor,
}

#[derive(Deserialize)]
struct Variables {
  state: Actor,
}

impl From<Variables> for Observed {
  fn from(variables: Variables) -> Self {
    Self { actor: variables.state }
  }
}

#[derive(Clone, Copy, Debug)]
enum Host {
  WithoutCatcher,
  Catching,
}

impl Host {
  fn boundary(self) -> Arc<dyn ShardBoundary> {
    match self {
      | Self::WithoutCatcher => Arc::new(NoCatcherBoundary(ChannelBoundary::new())),
      | Self::Catching => Arc::new(ChannelBoundary::new()),
    }
  }
}

/// A host without a failure catcher: it keeps the default `failure_catcher`, which is `None`.
struct NoCatcherBoundary(ChannelBoundary);

impl ShardBoundary for NoCatcherBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }
}

#[derive(Clone, Copy, Debug)]
enum Input {
  Count,
  Stash,
  Unstash,
  DelegateToSame,
  DelegateToUnhandled,
  InterpretDeferred,
  BecomeTransformedTwice,
  UnstashIntoUnhandled,
  FailOtherwise,
}

#[derive(Default)]
struct Record {
  handled: usize,
  failure: Cause,
  terminated: bool,
  /// The stash of the last start.
  stash: Option<StashBuffer<Input>>,
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  /// Every start counts from zero, on a stash of its own.
  fn initial(&self) -> Behavior<Input> {
    let record = self.clone();
    Behaviors::with_stash(3, move |stash| {
      let previous = {
        let mut record = record.lock();
        record.handled = 0;
        record.stash.replace(stash.clone())
      };
      drop(previous);
      record.counting(stash)
    })
  }

  fn counting(&self, stash: StashBuffer<Input>) -> Behavior<Input> {
    let record = self.clone();
    Behaviors::try_receive(move |ctx, input: Input| {
      match input {
        | Input::Count => record.lock().handled += 1,
        | Input::Stash => stash.try_stash(Input::Count)?,
        | Input::Unstash => return stash.try_unstash_all(ctx, record.counting(stash.clone())),
        | Input::DelegateToSame => return ctx.try_delegate(Behaviors::same(), Input::Count),
        | Input::DelegateToUnhandled => return ctx.try_delegate(Behaviors::unhandled(), Input::Count),
        | Input::InterpretDeferred => {
          let deferred = Behaviors::setup(|_| Behaviors::ignore());
          return deferred.interpret_message(ctx, Input::Count).map(PartialReceive::into_behavior);
        },
        | Input::BecomeTransformedTwice => {
          let once = record.counting(stash.clone()).transform_messages(Some::<Input>);
          return Ok(once.transform_messages(Some::<Input>));
        },
        | Input::UnstashIntoUnhandled => return stash.try_unstash_all(ctx, Behaviors::unhandled()),
        | Input::FailOtherwise => return Err(TestError::new("another failure").into()),
      }
      Ok(Behaviors::same())
    })
  }

  /// The actor with `supervisor` around it. What fails passes the [`FailureWatch`] first.
  fn supervised(&self, supervisor: Supervisor) -> Behavior<Input> {
    let record = self.clone();
    let watched = Behaviors::intercept(move || FailureWatch(record.clone()), self.initial());
    match supervisor {
      | Supervisor::Unsupervised => watched,
      | Supervisor::ResumesMisuse => watched.on_failure::<BehaviorProtocolError>(SupervisorStrategy::resume()),
      | Supervisor::RestartsMisuse => watched.on_failure::<BehaviorProtocolError>(SupervisorStrategy::restart()),
      | Supervisor::ResumesOther => watched.on_failure::<TestError>(SupervisorStrategy::resume()),
    }
  }

  /// Spawns and watches the actor, and passes every message on.
  fn parent(&self, supervisor: Supervisor) -> Behavior<Input> {
    let record = self.clone();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Input>| {
      let actor = ctx.spawn(record.supervised(supervisor), "supervised");
      ctx.watch(&actor);
      let record = record.clone();
      Behaviors::receive_with_signal(
        move |_ctx, input: Input| {
          actor.tell(input);
          Behaviors::same()
        },
        move |_ctx, signal: &Signal| {
          record.lock().terminated |= signal.terminated().is_some();
          Behaviors::same()
        },
      )
    })
  }
}

/// Records the failure of a run by its type, and hands it on to the supervisor.
struct FailureWatch(SharedRecord);

impl BehaviorInterceptor<Input> for FailureWatch {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    message: Input,
    target: &ReceiveTarget<'_, Input>,
  ) -> result::Result<PartialReceive<Input>, ActorError> {
    target.apply(ctx, message).inspect_err(|error| self.0.lock().failure = Cause::of(error))
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    signal: &Signal,
    target: &SignalTarget<'_, Input>,
  ) -> result::Result<Behavior<Input>, ActorError> {
    target.apply(ctx, signal)
  }
}

struct Run {
  system: ActorSystem<Input>,
  supervisor: Supervisor,
  record: SharedRecord,
}

impl Run {
  fn start(host: Host, supervisor: Supervisor) -> Self {
    let record = SharedRecord::default();
    let mut system = ActorSystem::new(record.parent(supervisor), "TypedBehaviorMisuseReplay", host.boundary());
    system.run_until_idle();
    Self { system, supervisor, record }
  }

  fn tell(&mut self, input: Input) {
    self.system.tell(input);
    self.system.run_until_idle();
  }

  fn observe(&self) -> Actor {
    let record = self.record.lock();
    let phase = if record.terminated { Phase::Stopped } else { Phase::Running };
    let held = record.stash.as_ref().map_or(0, StashBuffer::size);
    Actor {
      phase,
      supervisor: self.supervisor,
      handled: record.handled,
      // The stash ends with the actor.
      stashed: if record.terminated { 0 } else { held },
      failure: record.failure,
    }
  }
}

impl Drop for Run {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

struct Misuse {
  host: Host,
  run: Option<Run>,
}

impl ReplayDriver for Misuse {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let supervisor = match step.action_taken() {
      | "init" => {
        self.run = None;
        return Ok(());
      },
      | "spawnUnsupervised" => Some(Supervisor::Unsupervised),
      | "spawnResumesMisuse" => Some(Supervisor::ResumesMisuse),
      | "spawnRestartsMisuse" => Some(Supervisor::RestartsMisuse),
      | "spawnResumesOther" => Some(Supervisor::ResumesOther),
      | _ => None,
    };
    if let Some(supervisor) = supervisor {
      self.run = Some(Run::start(self.host, supervisor));
      return Ok(());
    }
    // A mutant sends what the rule that it breaks is about.
    let input = match step.action_taken() {
      | "count" | "tellStopped" => Input::Count,
      | "stash" => Input::Stash,
      | "unstash" => Input::Unstash,
      | "delegateToSame" | "mutantMisuseStops" | "mutantOtherClassResumes" => Input::DelegateToSame,
      | "delegateToUnhandled" => Input::DelegateToUnhandled,
      | "interpretDeferred" | "mutantResumeForgets" | "mutantRestartKeeps" => Input::InterpretDeferred,
      | "becomeTransformedTwice" | "mutantConflictMistold" => Input::BecomeTransformedTwice,
      | "unstashIntoUnhandled" | "mutantUnstashDrops" => Input::UnstashIntoUnhandled,
      | "failOtherwise" => Input::FailOtherwise,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    self.run.as_mut().ok_or_else(|| io::Error::other("a walk spawns the actor first"))?.tell(input);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Misuse {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Misuse> for Observed {
  fn from_driver(driver: &Misuse) -> Result<Self> {
    Ok(Self { actor: driver.run.as_ref().map_or_else(Actor::default, Run::observe) })
  }
}

/// Replays the walks that take the steps of the action `step` of the spec.
fn replay(host: Host, step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Misuse { host, run: None });
  let config = Config {
    test_name: format!("typed_behavior_misuse_contract {step} {host:?}"),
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

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_behavior_misuse_matches_quint_spec() {
  let expected = [
    "init",
    "spawnUnsupervised",
    "spawnResumesMisuse",
    "spawnRestartsMisuse",
    "spawnResumesOther",
    "count",
    "stash",
    "unstash",
    "delegateToSame",
    "delegateToUnhandled",
    "interpretDeferred",
    "becomeTransformedTwice",
    "unstashIntoUnhandled",
    "failOtherwise",
    "tellStopped",
  ];
  for host in HOSTS {
    let walks = replay(host, "step");
    assert!(walks.divergences.is_empty(), "{host:?}: the actor diverges at {:?}", walks.divergences);
    assert_eq!(walks.actions, expected.map(str::to_owned).into(), "{host:?}: the walks take every action");
  }
}

/// Each broken rule must part from the actor at its own action, and only in the field that it breaks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_behavior_misuse_rejects_each_mutant() {
  for (mutant, field) in [
    // The actor resumes after a misuse that its supervisor names.
    ("mutantMisuseStops", "phase"),
    // The actor stops after a misuse that its supervisor does not name.
    ("mutantOtherClassResumes", "phase"),
    // The resumed actor keeps its count, and the restarted one does not.
    ("mutantResumeForgets", "handled"),
    ("mutantRestartKeeps", "handled"),
    // The refused unstash takes no message.
    ("mutantUnstashDrops", "stashed"),
    // The failure tells the conflict of two transformations.
    ("mutantConflictMistold", "failure"),
  ] {
    for host in HOSTS {
      let walks = replay(host, &format!("{mutant}Step"));
      let divergence = (mutant.to_owned(), vec![field.to_owned()]);
      assert_eq!(walks.divergences, [divergence].into(), "{host:?}: `{mutant}` must diverge on `{field}` alone");
    }
  }
}
