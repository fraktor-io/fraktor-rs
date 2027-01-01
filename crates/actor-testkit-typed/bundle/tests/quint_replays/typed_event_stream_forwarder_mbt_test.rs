// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor-typed/kernel/specs/interface/typed_event_stream_forwarder_contract.qnt on the
//! event stream of a real `ActorTestKit` (#431, #3957).
//!
//! `subscribe`, `unsubscribe` and `publish` are commands of the typed stream. A `subscribe` may also
//! subscribe the actor itself to the dead letters of the classic stream, before or after the command. `pick` and `tell` are one
//! publication on the classic stream from a thread of its own. A function reference listens to the class
//! of the event itself, so the stream tells it before the typed subscribers, on the thread of the
//! publisher. It keeps the publication between `pick` and `tell`.

use std::{
  io,
  sync::{
    mpsc::{self, RecvTimeoutError},
    Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter as ClassicDeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    setup::ActorSystemSetup,
    Dropped as ClassicDropped,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  eventstream::{AllDeadLetters, DeadLetter, Dropped, EventStream, EventStreamCommand},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_event_stream_forwarder_contract.qnt";
const SAMPLES: usize = 40;
const STEPS: usize = 9;

/// The message of every event that a walk publishes.
struct Published;

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Who {
  First,
  Second,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Topic {
  AnyDeadLetter,
  OnlyDeadLetter,
}

/// When the actor itself is subscribed on the classic stream as well.
#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Beside {
  NoClassic,
  ClassicFirst,
  ClassicLast,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Event {
  DeadLetter,
  Dropped,
}

/// What a subscriber receives.
#[derive(Debug)]
enum Got {
  Event(Event),
  /// An event of the system itself, which no walk has published.
  Foreign,
  /// Sent behind the events of a step.
  Fence,
}

impl Got {
  fn event(event: Event, published: Option<()>) -> Self {
    published.map_or(Self::Foreign, |()| Self::Event(event))
  }
}

impl From<DeadLetter> for Got {
  fn from(event: DeadLetter) -> Self {
    Self::event(Event::DeadLetter, event.with_message::<Published, _>(|_| ()))
  }
}

impl From<AllDeadLetters> for Got {
  fn from(event: AllDeadLetters) -> Self {
    match event {
      | AllDeadLetters::DeadLetter(event) => event.into(),
      | AllDeadLetters::Dropped(event) => Self::event(Event::Dropped, event.with_message::<Published, _>(|_| ())),
      | _ => Self::Foreign,
    }
  }
}

/// The command behind the ones that a step has sent.
#[derive(Clone, Debug, PartialEq)]
struct Settled;

/// What one subscriber has received.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Received {
  received: Vec<Event>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  first: Received,
  second: Received,
}

/// The publication of the other thread, which goes on when the sender is dropped.
struct Publication {
  go_on: mpsc::Sender<()>,
  publisher: JoinHandle<()>,
}

struct Scene {
  subscribers: [TestProbe<Got>; 2],
  settled: TestProbe<Settled>,
  publication: Option<Publication>,
  observed: Observed,
  kit: ActorTestKit,
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

impl Scene {
  fn start() -> Self {
    // The listener that logs dead letters would log every one of a walk.
    let quiet = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let kit = ActorTestKit::with_setup("TypedEventStreamMbt", quiet);
    let settled = kit.create_test_probe();
    kit.system().event_stream().tell(EventStream::subscribe::<Settled>(settled.actor_ref().clone()));
    let subscribers = [kit.create_test_probe(), kit.create_test_probe()];
    let mut scene = Self { subscribers, settled, publication: None, observed: Observed::default(), kit };
    scene.settle();
    scene
  }

  fn command(&mut self, command: EventStreamCommand) {
    self.kit.system().event_stream().tell(command);
    self.settle();
  }

  fn subscribe(&mut self, who: Who, topic: Topic, classic: Beside) {
    let subscriber = self.subscribers[who as usize].actor_ref().clone();
    if classic == Beside::ClassicFirst {
      self.subscribe_classic(&subscriber);
    }
    self.command(match topic {
      | Topic::AnyDeadLetter => EventStream::subscribe(subscriber.narrow::<AllDeadLetters>()),
      | Topic::OnlyDeadLetter => EventStream::subscribe(subscriber.narrow::<DeadLetter>()),
    });
    if classic == Beside::ClassicLast {
      self.subscribe_classic(&subscriber);
    }
  }

  fn subscribe_classic(&self, subscriber: &ActorRef<Got>) {
    let stream = self.kit.system().classic().event_stream();
    stream.subscribe(subscriber.to_classic(), EventClass::of::<ClassicDeadLetter>());
  }

  /// Publishes a dead letter on the classic stream once the classic subscription of the first actor is
  /// there ahead of its typed one.
  fn publish_after_classic_first(&mut self) {
    self.subscribe(Who::First, Topic::OnlyDeadLetter, Beside::ClassicFirst);
    self.pick(Event::DeadLetter);
    self.tell();
  }

  fn unsubscribe(&mut self, who: Who) {
    self.command(EventStream::unsubscribe(self.subscribers[who as usize].actor_ref().clone()));
  }

  fn nobody(&self) -> ClassicActorRef {
    self.kit.system().classic().dead_letters()
  }

  fn dead_letter(&self) -> ClassicDeadLetter {
    ClassicDeadLetter::new(Published, self.nobody(), self.nobody())
  }

  fn dropped(&self) -> ClassicDropped {
    ClassicDropped::new(Published, "published by the walk", None, self.nobody())
  }

  fn publish(&mut self, event: Event) {
    self.command(match event {
      | Event::DeadLetter => EventStream::publish(DeadLetter::from_classic(self.dead_letter())),
      | Event::Dropped => EventStream::publish(Dropped::from_classic(self.dropped())),
    });
  }

  fn pick(&mut self, event: Event) {
    match event {
      | Event::DeadLetter => self.pick_for(self.dead_letter()),
      | Event::Dropped => self.pick_for(self.dropped()),
    }
    self.settle();
  }

  /// Publishes `event` on another thread, and returns once the stream has picked the subscribers.
  fn pick_for<E: Send + Sync + 'static>(&mut self, event: E) {
    assert!(self.publication.is_none(), "the model tells the subscribers before it picks again");
    let classic = self.kit.system().classic();
    let stream = classic.event_stream();
    let (picked, wait_until_picked) = mpsc::channel();
    let (go_on, wait_to_go_on) = mpsc::channel::<()>();
    let wait_to_go_on = Mutex::new(wait_to_go_on);
    let limit = limit();
    let gate = classic.downgrade().function_ref("gate", move |_, _| {
      picked.send(()).expect("the walk waits for the publication");
      let went_on = wait_to_go_on.lock().expect("no publication panics here").recv_timeout(limit);
      assert_eq!(went_on, Err(RecvTimeoutError::Disconnected), "the walk goes on in time");
    });
    assert!(stream.subscribe(Some(gate.clone()), EventClass::of::<E>()));
    let publisher = thread::spawn({
      let stream = stream.clone();
      move || stream.publish(event)
    });
    wait_until_picked.recv_timeout(limit).expect("the stream picks the subscribers");
    stream.unsubscribe_all(Some(gate));
    self.publication = Some(Publication { go_on, publisher });
  }

  fn tell(&mut self) {
    self.finish_publication();
    self.settle();
  }

  fn finish_publication(&mut self) {
    if let Some(Publication { go_on, publisher }) = self.publication.take() {
      drop(go_on);
      publisher.join().expect("the publication returns");
    }
  }

  /// Waits for the typed stream, and reads what the subscribers were sent before that.
  fn settle(&mut self) {
    self.kit.system().event_stream().tell(EventStream::publish(Settled));
    self.settled.expect_message(Settled);
    self.kit.system().classic().downgrade().run_until_idle();
    let received = [&mut self.observed.first.received, &mut self.observed.second.received];
    for (probe, received) in self.subscribers.iter().zip(received) {
      probe.actor_ref().tell(Got::Fence);
      loop {
        match probe.receive_message() {
          | Got::Event(event) => received.push(event),
          | Got::Foreign => {},
          | Got::Fence => break,
        }
      }
    }
  }
}

impl Drop for Scene {
  /// A walk may end between `pick` and `tell`.
  fn drop(&mut self) {
    self.finish_publication();
  }
}

#[derive(Default)]
struct Subscriptions {
  scene: Option<Scene>,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for Subscriptions {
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
      | "subscribe" => scene.subscribe(pick(step, "who")?, pick(step, "topic")?, pick(step, "classic")?),
      | "unsubscribe" => scene.unsubscribe(pick(step, "who")?),
      | "publish" => scene.publish(pick(step, "event")?),
      | "pick" => scene.pick(pick(step, "event")?),
      | "tell" | "mutantTellsTheLaterSubscribers" => scene.tell(),
      | "mutantUnsubscribeLosesThePicked" => scene.unsubscribe(pick(step, "loser")?),
      | "mutantTellsPerTopic" => scene.publish(Event::DeadLetter),
      | "mutantClassicHidesTheEvent" => scene.publish_after_classic_first(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Subscriptions {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Subscriptions> for Observed {
  fn from_driver(driver: &Subscriptions) -> Result<Self> {
    let scene = driver.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(scene.observed.clone())
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Subscriptions::default());
  let config = Config {
    test_name: format!("typed_event_stream_forwarder {step}"),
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
  let walks = replay(mode, "step");
  assert!(walks.divergences.is_empty(), "the stream differs from the model after {:?}", walks.divergences);
  let actions = ["init", "pick", "publish", "subscribe", "tell", "unsubscribe"];
  assert_eq!(walks.actions, actions.map(str::to_owned).into(), "the walks take every action");
}

/// The other thread tells whoever it has picked, so a model that loses the event at the
/// `unsubscribe` differs when the thread goes on. Each list names the subscribers that differ in
/// the first wrong step of a walk.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let (first, second, both) = (["first"].as_slice(), ["second"].as_slice(), ["first", "second"].as_slice());
  for (mutant, action, differing) in [
    ("UnsubscribeLosesThePicked", "tell", [first, second, both].as_slice()),
    ("TellsTheLaterSubscribers", "mutantTellsTheLaterSubscribers", &[first, second]),
    ("TellsPerTopic", "mutantTellsPerTopic", &[first]),
    ("ClassicHidesTheEvent", "mutantClassicHidesTheEvent", &[first]),
  ] {
    let walks = replay(mode, &format!("mutantStep{mutant}"));
    let divergences =
      differing.iter().map(|fields| (action.to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()));
    assert_eq!(walks.divergences, divergences.collect(), "only the mutant {mutant} differs, at `{action}`");
  }
}

#[test]
fn typed_event_stream_forwarder_contract_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_event_stream_forwarder_contract_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_event_stream_forwarder_contract_matches_quint_spec() {
  assert_matches_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_event_stream_forwarder_contract_rejects_each_mutant() {
  assert_rejects_each_mutant(from_env());
}
