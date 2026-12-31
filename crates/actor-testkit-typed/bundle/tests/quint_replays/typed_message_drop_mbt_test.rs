// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor-typed/kernel/specs/interface/typed_message_drop_contract.qnt on the system
//! of a real `ActorTestKit` (#3919): an actor is sent messages whose drop panics or not, and the
//! starts of its behavior, the drops, the errors of the log and the end of the actor must follow
//! the model.

use std::{io, result, sync::mpsc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_message_drop_contract.qnt";
const SAMPLES: usize = 30;
const STEPS: usize = 7;
const DROP_PANIC: &str = "the message panics as it is dropped";

/// How the drop of a message ends.
#[derive(Clone, Copy, PartialEq)]
enum End {
  Ordinary,
  Panics,
  /// Of a message behind each one of the model. Its end shows that the actor is done with that one.
  Fence,
}

struct Request {
  end: End,
  events: mpsc::Sender<Event>,
}

impl Request {
  fn tell(&self, event: Event) {
    // Nobody listens any more once a walk has ended.
    drop(self.events.send(event));
  }
}

impl Drop for Request {
  fn drop(&mut self) {
    self.tell(match self.end {
      | End::Ordinary => Event::Dropped,
      | End::Panics => Event::Panicked,
      | End::Fence => Event::Fence,
    });
    assert!(self.end != End::Panics, "{DROP_PANIC}");
  }
}

#[derive(Debug)]
enum Event {
  Started,
  Handled,
  Dropped,
  Panicked,
  Error,
  /// The fence has become a dead letter, as its actor has stopped.
  FenceLost,
  Fence,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  Ignores,
  Declines,
  Takes,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Unsupervised,
  Resumes,
  Restarts,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Life {
  #[default]
  NotStarted,
  Running,
  Stopped,
}

/// What a user sees of the actor, its messages and the log of the system.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  life: Life,
  starts: u32,
  handled: u32,
  dropped: u32,
  panicked: u32,
  errors: u32,
}

fn behavior(answer: Answer, events: mpsc::Sender<Event>) -> Behavior<Request> {
  Behaviors::setup(move |_| {
    events.send(Event::Started).expect("the walk goes on");
    match answer {
      | Answer::Ignores => Behaviors::ignore(),
      | Answer::Declines => Behaviors::empty(),
      | Answer::Takes => Behaviors::receive_message(|request: Request| {
        if request.end != End::Fence {
          request.tell(Event::Handled);
        }
        Behaviors::same()
      }),
    }
  })
}

/// Passes a message on by value, as an interceptor of an application does.
struct PassOn;

impl BehaviorInterceptor<Request> for PassOn {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Request>,
    message: Request,
    target: &ReceiveTarget<'_, Request>,
  ) -> result::Result<PartialReceive<Request>, ActorError> {
    target.apply(ctx, message)
  }
}

/// What the behavior of the actor stands below, beside its supervisor.
#[derive(Clone, Copy, Debug)]
enum Below {
  Nothing,
  Interceptor,
}

/// One actor of a system of its own.
struct Scene {
  kit: ActorTestKit,
  sender: mpsc::Sender<Event>,
  events: mpsc::Receiver<Event>,
  actor: Option<ActorRef<Request>>,
  observed: Observed,
}

impl Scene {
  fn start() -> Self {
    let (sender, events) = mpsc::channel();
    // The listener that logs dead letters would hold every unhandled message for a while.
    let quiet = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let kit = ActorTestKit::with_setup("TypedMessageDropMbt", quiet);
    let classic = kit.system().classic();
    let seen = sender.clone();
    let listener = classic.downgrade().function_ref("events", move |_, message| {
      let event = if let Some(error) = message.downcast_ref::<Error>() {
        error.message().is_some_and(|text| text.contains(DROP_PANIC)).then_some(Event::Error)
      } else {
        Some(Event::FenceLost)
      };
      if let Some(event) = event {
        // Nobody listens any more once a walk has ended.
        drop(seen.send(event));
      }
    });
    for class in [EventClass::of::<Error>(), EventClass::of::<DeadLetter>()] {
      assert!(classic.event_stream().subscribe(Some(listener.clone()), class));
    }
    Self { kit, sender, events, actor: None, observed: Observed::default() }
  }

  fn spawn(&mut self, below: Below, answer: Answer, strategy: Strategy) {
    let behavior = match below {
      | Below::Nothing => behavior(answer, self.sender.clone()),
      | Below::Interceptor => Behaviors::intercept(|| PassOn, behavior(answer, self.sender.clone())),
    };
    let supervised = match strategy {
      | Strategy::Unsupervised => behavior,
      | Strategy::Resumes => Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume()),
      | Strategy::Restarts => Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart()),
    };
    self.actor = Some(self.kit.spawn(supervised));
    self.settle();
  }

  fn tell(&mut self, end: End) {
    self.send(end);
    self.settle();
  }

  fn send(&self, end: End) {
    let actor = self.actor.as_ref().expect("the model starts the actor first");
    actor.tell(Request { end, events: self.sender.clone() });
  }

  /// Sends a fence, and notes what is seen until its end.
  fn settle(&mut self) {
    self.send(End::Fence);
    self.kit.system().classic().downgrade().run_until_idle();
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    self.observed.life = Life::Running;
    loop {
      match self.events.recv_timeout(limit).expect("the fence ends") {
        | Event::Started => self.observed.starts += 1,
        | Event::Handled => self.observed.handled += 1,
        | Event::Dropped => self.observed.dropped += 1,
        | Event::Panicked => {
          self.observed.dropped += 1;
          self.observed.panicked += 1;
        },
        | Event::Error => self.observed.errors += 1,
        | Event::FenceLost => self.observed.life = Life::Stopped,
        | Event::Fence => return,
      }
    }
  }
}

struct MessageDrops {
  below: Below,
  scene: Option<Scene>,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for MessageDrops {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.scene = Some(Scene::start());
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match step.action_taken() {
      | "start" => scene.spawn(self.below, pick(step, "answer")?, pick(step, "strategy")?),
      | "tellOrdinary" | "mutantUntakenIsKept" => scene.tell(End::Ordinary),
      | "tellBrittle"
      | "mutantUntakenStops"
      | "mutantUntakenRestarts"
      | "mutantUntakenIsSilent"
      | "mutantTakenIsForgiven" => scene.tell(End::Panics),
      | "rest" => scene.settle(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for MessageDrops {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<MessageDrops> for Observed {
  fn from_driver(driver: &MessageDrops) -> Result<Self> {
    let scene = driver.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(scene.observed)
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(mode: ReplayMode, below: Below, step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(MessageDrops { below, scene: None });
  let config = Config {
    test_name: format!("typed_message_drop {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  for below in [Below::Nothing, Below::Interceptor] {
    let walks = replay(mode, below, "step");
    assert!(walks.divergences.is_empty(), "{below:?}: the actor differs from the model after {:?}", walks.divergences);
    let actions = ["init", "rest", "start", "tellBrittle", "tellOrdinary"];
    assert_eq!(walks.actions, actions.map(str::to_owned).into(), "{below:?}: the walks take every action");
  }
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, field) in [
    ("UntakenStops", "life"),
    ("UntakenRestarts", "starts"),
    ("UntakenIsSilent", "errors"),
    ("UntakenIsKept", "dropped"),
    ("TakenIsForgiven", "life"),
  ] {
    for below in [Below::Nothing, Below::Interceptor] {
      let walks = replay(mode, below, &format!("mutantStep{mutant}"));
      let divergence = (format!("mutant{mutant}"), vec![field.to_owned()]);
      assert_eq!(walks.divergences, [divergence].into(), "{below:?}: only the mutant {mutant} differs, in `{field}`");
    }
  }
}

#[test]
fn typed_message_drop_contract_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_message_drop_contract_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_drop_contract_matches_quint_spec() {
  assert_matches_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_drop_contract_rejects_each_mutant() {
  assert_rejects_each_mutant(from_env());
}
