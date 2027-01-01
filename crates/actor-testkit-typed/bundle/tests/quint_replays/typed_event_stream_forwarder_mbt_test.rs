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
//!
//! `fillUp` unsubscribes the actor, holds it in a message and fills its bounded mailbox, and `takeAgain`
//! lets it go on. `stop` unsubscribes the actor and stops it. Both come after a `pick`, or pick an event
//! themselves. The dead letters about what the mailbox
//! turned away are read from the classic stream.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, RecvTimeoutError},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter as ClassicDeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    setup::ActorSystemSetup,
    Dropped as ClassicDropped,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::Behaviors,
  eventstream::{AllDeadLetters, DeadLetter, Dropped, EventStream, EventStreamCommand},
  props::MailboxSelector,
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
/// The messages that the mailbox of a subscriber has room for.
const ROOM: usize = 8;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Event {
  DeadLetter,
  Dropped,
}

/// Why a mailbox turns an event away.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Refusal {
  Full,
  Closed,
}

/// The events that a mailbox turned away in the walks of one replay, and why.
type TurnedAway = Rc<RefCell<BTreeSet<(Refusal, Event)>>>;

/// What a subscriber receives.
#[derive(Debug)]
enum Got {
  Event(Event),
  /// An event of the system itself, which no walk has published.
  Foreign,
  /// Sent behind the events of a step.
  Fence,
  /// Holds the subscriber until the sender is dropped.
  Hold(mpsc::Receiver<()>),
  /// Takes up room in the mailbox.
  Filling,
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
  letters: usize,
}

/// A typed actor with a bounded mailbox, and what it has received.
struct Subscriber {
  actor: ActorRef<Got>,
  received: mpsc::Receiver<Got>,
  /// Dropped to let the actor go on.
  held: Option<mpsc::Sender<()>>,
  stopped: bool,
}

impl Subscriber {
  fn start(kit: &ActorTestKit) -> Self {
    let (receive, received) = mpsc::channel();
    let behavior = Behaviors::receive_message(move |message: Got| {
      let held = if let Got::Hold(held) = message {
        receive.send(Got::Fence).expect("the walk waits until the actor is held");
        held
      } else {
        // A walk may end before the actor has emptied its mailbox.
        drop(receive.send(message));
        return Behaviors::same();
      };
      assert_eq!(held.recv(), Err(mpsc::RecvError), "the walk lets the actor go on");
      Behaviors::same()
    });
    Self { actor: kit.spawn_with_props(behavior, MailboxSelector::bounded(ROOM)), received, held: None, stopped: false }
  }

  /// Returns the events that the actor has received before a fence, which the actor sends back.
  fn events_before_the_fence(&self) -> Vec<Event> {
    let mut events = Vec::new();
    loop {
      match self.received.recv_timeout(limit()).expect("the actor handles the fence") {
        | Got::Event(event) => events.push(event),
        | Got::Fence => return events,
        | _ => {},
      }
    }
  }

  fn fill_up(&mut self) {
    let (held, hold) = mpsc::channel();
    self.actor.tell(Got::Hold(hold));
    assert_eq!(self.events_before_the_fence(), [], "every step reads the events that came before");
    (0..ROOM).for_each(|_| self.actor.tell(Got::Filling));
    self.held = Some(held);
  }

  /// Lets the actor go on, and waits until its mailbox has room again.
  fn take_again(&mut self) {
    self.held = None;
    for _ in 0..ROOM {
      let next = self.received.recv_timeout(limit()).expect("the actor goes on");
      assert!(matches!(next, Got::Filling), "the full mailbox took nothing else: {next:?}");
    }
  }

  fn refusal(&self) -> Option<Refusal> {
    if self.stopped {
      Some(Refusal::Closed)
    } else {
      self.held.as_ref().map(|_| Refusal::Full)
    }
  }

  fn read(&self) -> Vec<Event> {
    if self.refusal().is_some() {
      return Vec::new();
    }
    self.actor.tell(Got::Fence);
    self.events_before_the_fence()
  }
}

/// The publication of the other thread, which goes on when the sender is dropped.
struct Publication {
  event: Event,
  /// The subscribers that left before they were told.
  left: BTreeSet<usize>,
  go_on: mpsc::Sender<()>,
  publisher: JoinHandle<()>,
}

struct Scene {
  subscribers: [Subscriber; 2],
  letters: Arc<AtomicUsize>,
  settled: TestProbe<Settled>,
  publication: Option<Publication>,
  observed: Observed,
  turned_away: TurnedAway,
  kit: ActorTestKit,
}

fn classic(subscriber: &ActorRef<Got>) -> ClassicActorRef {
  subscriber.to_classic().expect("an actor of the system")
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

impl Scene {
  fn start(turned_away: TurnedAway) -> Self {
    // The listener that logs dead letters would log every one of a walk.
    let quiet = DeadLetterSettings::new(DeadLetterLogLimit::Off, None);
    // A subscriber is held in a message while the walk goes on, so it needs a thread of its own.
    let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
    let setup =
      ActorSystemSetup::empty().with_setup(quiet).with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let kit = ActorTestKit::with_setup("TypedEventStreamMbt", setup);
    let settled = kit.create_test_probe();
    kit.system().event_stream().tell(EventStream::subscribe::<Settled>(settled.actor_ref().clone()));
    let subscribers = [Subscriber::start(&kit), Subscriber::start(&kit)];
    let letters = Self::count_letters(&kit, subscribers.each_ref().map(|subscriber| classic(&subscriber.actor)));
    let observed = Observed::default();
    let mut scene = Self { subscribers, letters, settled, publication: None, observed, turned_away, kit };
    scene.settle();
    scene
  }

  /// Counts the dead letters about messages that one of `subscribers` did not take.
  fn count_letters(kit: &ActorTestKit, subscribers: [ClassicActorRef; 2]) -> Arc<AtomicUsize> {
    let letters = Arc::<AtomicUsize>::default();
    let (count, system) = (Arc::clone(&letters), kit.system().classic());
    let recorder = system.downgrade().function_ref("letters", move |_, event| {
      let letter = event.downcast_ref::<ClassicDeadLetter>().expect("a dead letter");
      if subscribers.contains(letter.recipient()) {
        count.fetch_add(1, Ordering::SeqCst);
      }
    });
    assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<ClassicDeadLetter>()));
    letters
  }

  fn command(&mut self, command: EventStreamCommand) {
    self.kit.system().event_stream().tell(command);
    self.settle();
  }

  fn subscribe(&mut self, who: Who, topic: Topic, classic: Beside) {
    let subscriber = self.subscribers[who as usize].actor.clone();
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
    stream.subscribe(Some(classic(subscriber)), EventClass::of::<ClassicDeadLetter>());
  }

  /// Publishes a dead letter on the classic stream once the classic subscription of the first actor is
  /// there ahead of its typed one.
  fn publish_after_classic_first(&mut self) {
    self.subscribe(Who::First, Topic::OnlyDeadLetter, Beside::ClassicFirst);
    self.pick(Event::DeadLetter);
    self.tell();
  }

  fn unsubscribe(&mut self, who: Who) {
    self.command(EventStream::unsubscribe(self.subscribers[who as usize].actor.clone()));
  }

  /// Unsubscribes the actor that the other thread still has an event for, which is `event` if it had none.
  fn leave(&mut self, who: Who, event: Event) {
    if self.publication.is_none() {
      self.pick(event);
    }
    self.unsubscribe(who);
    self.publication.as_mut().expect("the other thread has an event").left.insert(who as usize);
  }

  fn fill_up(&mut self, who: Who, event: Event) {
    self.leave(who, event);
    self.subscribers[who as usize].fill_up();
    self.settle();
  }

  fn stop(&mut self, who: Who, event: Event) {
    self.leave(who, event);
    let subscriber = &mut self.subscribers[who as usize];
    self.kit.stop_within(&subscriber.actor, limit());
    subscriber.stopped = true;
    self.settle();
  }

  fn take_again(&mut self, who: Who) {
    self.subscribers[who as usize].take_again();
    self.settle();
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
      | Event::DeadLetter => self.pick_for(event, self.dead_letter()),
      | Event::Dropped => self.pick_for(event, self.dropped()),
    }
    self.settle();
  }

  /// Publishes `published` on another thread, and returns once the stream has picked the subscribers.
  fn pick_for<E: Send + Sync + 'static>(&mut self, event: Event, published: E) {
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
      move || stream.publish(published)
    });
    wait_until_picked.recv_timeout(limit).expect("the stream picks the subscribers");
    stream.unsubscribe_all(Some(gate));
    self.publication = Some(Publication { event, left: BTreeSet::new(), go_on, publisher });
  }

  fn tell(&mut self) {
    if let Some(Publication { event, left, .. }) = &self.publication {
      let refusals = left.iter().filter_map(|who| self.subscribers[*who].refusal());
      self.turned_away.borrow_mut().extend(refusals.map(|refusal| (refusal, *event)));
    }
    self.finish_publication();
    self.settle();
  }

  fn finish_publication(&mut self) {
    if let Some(Publication { go_on, publisher, .. }) = self.publication.take() {
      drop(go_on);
      publisher.join().expect("the publication returns");
    }
  }

  /// Waits for the typed stream, and reads what the subscribers were sent before that.
  fn settle(&mut self) {
    self.kit.system().event_stream().tell(EventStream::publish(Settled));
    self.settled.expect_message(Settled);
    let received = [&mut self.observed.first.received, &mut self.observed.second.received];
    for (subscriber, received) in self.subscribers.iter().zip(received) {
      received.extend(subscriber.read());
    }
    self.observed.letters = self.letters.load(Ordering::SeqCst);
  }
}

impl Drop for Scene {
  /// A walk may end between `pick` and `tell`, and while a subscriber is held.
  fn drop(&mut self) {
    self.finish_publication();
    self.subscribers.iter_mut().for_each(|subscriber| subscriber.held = None);
  }
}

#[derive(Default)]
struct Subscriptions {
  scene: Option<Scene>,
  turned_away: TurnedAway,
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
      self.scene = Some(Scene::start(Rc::clone(&self.turned_away)));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match step.action_taken() {
      | "subscribe" => scene.subscribe(pick(step, "who")?, pick(step, "topic")?, pick(step, "classic")?),
      | "unsubscribe" => scene.unsubscribe(pick(step, "who")?),
      | "fillUp" => scene.fill_up(pick(step, "who")?, pick(step, "event")?),
      | "stop" => scene.stop(pick(step, "who")?, pick(step, "event")?),
      | "takeAgain" => scene.take_again(pick(step, "who")?),
      | "publish" => scene.publish(pick(step, "event")?),
      | "pick" => scene.pick(pick(step, "event")?),
      | "tell"
      | "mutantTellsTheLaterSubscribers"
      | "mutantFullMailboxDropsTheDeadLetter"
      | "mutantClosedMailboxKeepsTheDeadLetter" => scene.tell(),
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

/// Replays the walks of the action `step` of the spec, and returns what mailboxes turned away in them as well.
fn replay(mode: ReplayMode, step: &str) -> (Walks, BTreeSet<(Refusal, Event)>) {
  let turned_away = TurnedAway::default();
  let subscriptions = Subscriptions { scene: None, turned_away: Rc::clone(&turned_away) };
  let (recorder, walks) = Recorder::over(subscriptions);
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
  (walks.finish(outcome), turned_away.take())
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (walks, turned_away) = replay(mode, "step");
  assert!(walks.divergences.is_empty(), "the stream differs from the model after {:?}", walks.divergences);
  let actions = ["fillUp", "init", "pick", "publish", "stop", "subscribe", "takeAgain", "tell", "unsubscribe"];
  assert_eq!(walks.actions, actions.map(str::to_owned).into(), "the walks take every action");
  let each =
    [Refusal::Full, Refusal::Closed].map(|refusal| [Event::DeadLetter, Event::Dropped].map(|event| (refusal, event)));
  assert_eq!(turned_away, each.into_iter().flatten().collect(), "a full and a closed mailbox turn each event away");
}

/// The other thread tells whoever it has picked, so a model that loses the event at the
/// `unsubscribe` differs when the thread goes on. Each list names what differs in the first wrong
/// step of a walk: what a subscriber received, or the dead letters about what a mailbox turned away.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let [first, second, both, letters]: [&[&str]; 4] = [&["first"], &["second"], &["first", "second"], &["letters"]];
  for (mutant, action, differing) in [
    ("UnsubscribeLosesThePicked", "tell", [first, second, both].as_slice()),
    ("TellsTheLaterSubscribers", "mutantTellsTheLaterSubscribers", &[first, second, both, letters]),
    ("TellsPerTopic", "mutantTellsPerTopic", &[first]),
    ("ClassicHidesTheEvent", "mutantClassicHidesTheEvent", &[first]),
    ("FullMailboxDropsTheDeadLetter", "mutantFullMailboxDropsTheDeadLetter", &[letters]),
    ("ClosedMailboxKeepsTheDeadLetter", "mutantClosedMailboxKeepsTheDeadLetter", &[letters]),
  ] {
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"));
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
