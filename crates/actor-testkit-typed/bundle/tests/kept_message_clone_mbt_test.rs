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

//! Replays what a `Clone` may do while the event whose message it clones is read or taken (#4178).
//!
//! In Pekko the event, the serializer and every reader refer to one object
//! (`actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567`). Here a reader of the box and an
//! actor get a clone while a serializer keeps the message, and the steps of the model go on in the middle
//! of that `Clone`. Every call runs in a thread of its own, so that a call that waits for itself is seen
//! as one that hangs.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  any::Any,
  cell::RefCell,
  io, mem,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetter as ClassicDeadLetter, setup::ActorSystemSetup},
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors, eventstream::DeadLetter};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "kept_message_clone_boundary";
const SPEC: &str = "../../actor-typed/kernel/specs/boundary/kept_message_clone_boundary.qnt";
const CLONE_PANIC: &str = "the clone panics (expected)";

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Event,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
  seen: Seen,
  is_kept: bool,
  phase: Phase,
  answer: Answer,
  answer_in_clone: Answer,
}

#[derive(Debug, Clone, Deserialize)]
struct Seen {
  process: Process,
  place: Place,
  begun: usize,
  returned: usize,
  got: usize,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Process {
  Runs,
  Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Place {
  InEvent,
  Taken,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Call {
  Reads,
  Takes,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Rests,
  Cloning(Call),
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Got,
  Nothing,
  Panicked,
  Hangs,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Event { seen, is_kept, phase, answer, answer_in_clone } = &self.state;
    vec![
      ("process", format!("{:?}", seen.process)),
      ("place", format!("{:?}", seen.place)),
      ("open calls", (seen.begun - seen.returned).to_string()),
      ("got", seen.got.to_string()),
      ("is kept", is_kept.to_string()),
      ("phase", format!("{phase:?}")),
      ("answer", format!("{answer:?}")),
      ("answer in clone", format!("{answer_in_clone:?}")),
    ]
  }
}

/// What the driver asks of a `Clone` that is in flight.
enum Order {
  Read(Sender<Answer>),
  Panic,
}

/// What the thread of a call reports.
enum Report {
  Cloning,
  Returned(Answer),
}

/// What the messages and the serializer of one walk share.
#[derive(Default)]
struct Scene {
  /// Where the next `Clone` reports and waits for orders. Any other one returns at once.
  on_clone: Mutex<Option<(Sender<Report>, Receiver<Order>)>>,
  held_by_serializer: Mutex<Option<Message>>,
  event: Mutex<Option<Arc<DeadLetter>>>,
  /// Whether the drops of the values of the user panic.
  armed: AtomicBool,
  got: AtomicUsize,
  /// Every message of this walk has a handle on this.
  messages: Arc<()>,
  /// Whether a thread of this walk never came back. It keeps the scene for good.
  hangs: AtomicBool,
}

impl Scene {
  fn event(&self) -> Arc<DeadLetter> {
    self.event.lock().unwrap().clone().expect("the event of this walk")
  }

  fn read_by_type(&self) -> Answer {
    self.event().with_message(|_: &Kept| ()).map_or(Answer::Nothing, |()| Answer::Got)
  }

  fn read_as_a_box(self: &Arc<Self>) -> Answer {
    let captured = Captured(Arc::clone(self));
    let event = self.event();
    let read = move |_: &Box<dyn Any + Send>| captured.touch();
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| event.with_message(read)));
    self.armed.store(false, Ordering::SeqCst);
    match outcome {
      | Ok(Some(())) => Answer::Got,
      | Ok(None) => Answer::Nothing,
      | Err(panic) => {
        assert_eq!(panic.downcast_ref::<&str>(), Some(&CLONE_PANIC), "the reader gets the panic of the `Clone`");
        Answer::Panicked
      },
    }
  }

  /// Hands the envelope of the event to an actor of a system without `serialize-messages`.
  fn take(&self) -> Answer {
    let (sender, received) = mpsc::channel();
    let guardian = Behaviors::receive_message(move |kept: Kept| {
      sender.send(kept).unwrap();
      Behaviors::same()
    });
    let mut system = ActorSystem::new(guardian, "Taker", Arc::new(ChannelBoundary::new()));
    system.run_until_idle();
    let target = system.guardian().classic_ref().unwrap();
    target.tell(self.event().classic().message().clone(), target.no_sender());
    system.run_until_idle();
    let taken = received.try_iter().count();
    self.got.fetch_add(taken, Ordering::SeqCst);
    if taken == 0 {
      Answer::Nothing
    } else {
      Answer::Got
    }
  }
}

/// The message that the serializer keeps. The scene has its handle and its event, so the message only
/// has a weak handle on the scene.
struct Kept {
  scene: Weak<Scene>,
  _alive: Arc<()>,
}

impl Kept {
  fn new(scene: &Arc<Scene>) -> Self {
    Self { scene: Arc::downgrade(scene), _alive: Arc::clone(&scene.messages) }
  }
}

impl Clone for Kept {
  fn clone(&self) -> Self {
    let scene = self.scene.upgrade().expect("whoever clones the message has the scene");
    let on_clone = scene.on_clone.lock().unwrap().take();
    if let Some((reports, orders)) = on_clone {
      reports.send(Report::Cloning).unwrap();
      // The driver ends the `Clone` by letting go of its side.
      for order in orders {
        match order {
          | Order::Read(answers) => answers.send(scene.read_by_type()).unwrap(),
          | Order::Panic => {
            scene.armed.store(true, Ordering::SeqCst);
            panic::panic_any(CLONE_PANIC);
          },
        }
      }
    }
    Self::new(&scene)
  }
}

/// A value that the closure of a reader owns.
struct Captured(Arc<Scene>);

impl Captured {
  /// Borrows the whole value, so that a closure owns it.
  const fn touch(&self) {
    let Self(_scene) = self;
  }
}

impl Drop for Captured {
  fn drop(&mut self) {
    assert!(!self.0.armed.load(Ordering::SeqCst), "the drop of a captured value panics (expected)");
  }
}

/// Keeps what it has read back. The event refers to actors of its system, so this only has a weak handle.
struct Keeper(Weak<Scene>);

impl Serializer for Keeper {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9002)
  }

  fn class_name(&self) -> &str {
    "app.Keeper"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let scene = self.0.upgrade().expect("the scene of this system");
    let kept = Message::new(Kept::new(&scene));
    *scene.held_by_serializer.lock().unwrap() = Some(kept.clone());
    Ok(kept)
  }
}

/// Makes an event whose message the serializer keeps.
fn keep_an_event() -> Arc<Scene> {
  let scene = Arc::new(Scene::default());
  let keeper = Arc::downgrade(&scene);
  let serialization = SerializationSetup::new(move |cx| {
    let bound = cx.types().register_cloneable::<Kept>("app.Kept");
    let keeper = Arc::new(Keeper(Weak::clone(&keeper))) as Arc<dyn Serializer>;
    vec![SerializerDetails::new("app", keeper, vec![bound])]
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(serialization);
  let mut system = ActorSystem::<()>::with_setup(Behaviors::ignore(), "Kept", Arc::new(ChannelBoundary::new()), setup);
  let (sender, letters) = mpsc::channel();
  let subscriber = Behaviors::receive_message(move |letter: ClassicDeadLetter| {
    sender.send(letter).unwrap();
    Behaviors::same()
  });
  let subscriber = system.system_actor_of(subscriber, "subscriber").unwrap().classic_ref().unwrap();
  system.classic().event_stream().subscribe(Some(subscriber), EventClass::of::<ClassicDeadLetter>());
  system.run_until_idle();
  system.dead_letters::<Kept>().unsafe_upcast::<Kept>().tell(Kept::new(&scene));
  system.run_until_idle();
  let event = DeadLetter::from_classic(letters.try_recv().expect("the subscriber gets the dead letter"));
  *scene.event.lock().unwrap() = Some(Arc::new(event));
  scene
}

/// Returns what `receiver` gets, or `None` from a thread that hangs.
fn within_the_limit<T>(scene: &Scene, receiver: &Receiver<T>) -> Option<T> {
  let received = receiver.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(20))).ok();
  if received.is_none() {
    scene.hangs.store(true, Ordering::SeqCst);
  }
  received
}

/// Runs `call` in a thread of its own.
fn elsewhere(scene: &Arc<Scene>, call: impl FnOnce(&Arc<Scene>) -> Answer + Send + 'static) -> Answer {
  let (sender, answers) = mpsc::channel();
  let shared = Arc::clone(scene);
  thread::spawn(move || {
    let answer = call(&shared);
    // The scene may go as soon as the answer is there.
    drop(shared);
    sender.send(answer)
  });
  within_the_limit(scene, &answers).unwrap_or(Answer::Hangs)
}

/// A call whose `Clone` is in flight.
struct InFlight {
  call: Call,
  orders: Sender<Order>,
  reports: Receiver<Report>,
}

struct CloneDriver {
  trail: Rc<RefCell<Trail>>,
  scene: Arc<Scene>,
  in_flight: Option<InFlight>,
  begun: usize,
  returned: usize,
  answer: Answer,
  answer_in_clone: Answer,
}

impl CloneDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    Self {
      trail,
      scene: keep_an_event(),
      in_flight: None,
      begun: 0,
      returned: 0,
      answer: Answer::NotAsked,
      answer_in_clone: Answer::NotAsked,
    }
  }

  fn call(&mut self, call: Call) {
    self.begun += 1;
    let (orders, received) = mpsc::channel();
    let (reporter, reports) = mpsc::channel();
    *self.scene.on_clone.lock().unwrap() = Some((reporter.clone(), received));
    let scene = Arc::clone(&self.scene);
    thread::spawn(move || {
      let answer = match call {
        | Call::Reads => scene.read_as_a_box(),
        | Call::Takes => scene.take(),
      };
      // The scene may go as soon as the answer is there.
      drop(scene);
      reporter.send(Report::Returned(answer))
    });
    self.wait_for(InFlight { call, orders, reports });
  }

  fn wait_for(&mut self, in_flight: InFlight) {
    match within_the_limit(&self.scene, &in_flight.reports) {
      | Some(Report::Cloning) => self.in_flight = Some(in_flight),
      | Some(Report::Returned(answer)) => {
        // A call without a `Clone` leaves the hook for it behind.
        drop(self.scene.on_clone.lock().unwrap().take());
        self.returned += 1;
        self.answer = answer;
      },
      | None => self.answer = Answer::Hangs,
    }
  }

  fn finish_clone(&mut self, last_order: Option<Order>) {
    let InFlight { call, orders, reports } = self.in_flight.take().expect("a `Clone` in flight");
    if let Some(order) = last_order {
      orders.send(order).expect("the `Clone` waits for orders");
    }
    drop(orders);
    self.wait_for(InFlight { call, orders: mpsc::channel().0, reports });
  }

  fn answered_in_clone(&mut self, answer: Answer) {
    self.begun += 1;
    self.returned += usize::from(answer != Answer::Hangs);
    self.answer_in_clone = answer;
  }

  fn read_in_clone(&mut self) {
    let (sender, answers) = mpsc::channel();
    let in_flight = self.in_flight.as_ref().expect("a `Clone` in flight");
    in_flight.orders.send(Order::Read(sender)).expect("the `Clone` waits for orders");
    self.answered_in_clone(within_the_limit(&self.scene, &answers).unwrap_or(Answer::Hangs));
  }
}

/// Ends a walk, after which nobody may keep its scene or one of its messages.
impl Drop for CloneDriver {
  fn drop(&mut self) {
    // A replay that fails already says why, and a thread that hangs keeps its scene.
    let has_failed = thread::panicking() || self.scene.hangs.load(Ordering::SeqCst);
    if let Some(InFlight { orders, reports, .. }) = self.in_flight.take() {
      // The `Clone` returns, and its call lets go of the scene before it reports.
      drop(orders);
      let report = within_the_limit(&self.scene, &reports);
      assert!(has_failed || report.is_some(), "the last call of a walk never returns");
    }
    if has_failed {
      return;
    }
    let scene = mem::take(&mut self.scene);
    let (reclaimed, messages) = (Arc::downgrade(&scene), Arc::downgrade(&scene.messages));
    drop(scene);
    assert!(reclaimed.upgrade().is_none(), "the scene of a walk outlives it");
    assert!(messages.upgrade().is_none(), "a message of a walk outlives it");
  }
}

impl ReplayDriver for CloneDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => *self = Self::new(Rc::clone(&self.trail)),
      | "readBox" => self.call(Call::Reads),
      | "take" => self.call(Call::Takes),
      | "readInClone" | "mutantReadInCloneWaits" => self.read_in_clone(),
      | "readMeanwhile" => {
        let answer = elsewhere(&self.scene, |scene| scene.read_by_type());
        self.answered_in_clone(answer);
      },
      | "takeMeanwhile" => {
        let answer = elsewhere(&self.scene, |scene| scene.take());
        self.answered_in_clone(answer);
      },
      | "letGo" => {
        let held = self.scene.held_by_serializer.lock().unwrap().take();
        drop(held);
      },
      | "cloneReturns" | "mutantTwoActorsGetIt" => self.finish_clone(None),
      | "clonePanics" | "mutantClonePanicEndsTheProcess" => self.finish_clone(Some(Order::Panic)),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    // A reading by the type needs no clone, so it only looks.
    let place = match elsewhere(&self.scene, |scene| scene.read_by_type()) {
      | Answer::Got => Place::InEvent,
      | Answer::Nothing => Place::Taken,
      | answer => return Err(io::Error::other(format!("a look at the event ends with {answer:?}")).into()),
    };
    let seen = Seen {
      // Two panics at once would end this process, and the replay with it.
      process: Process::Runs,
      place,
      begun: self.begun,
      returned: self.returned,
      got: self.scene.got.load(Ordering::SeqCst),
    };
    let state = Event {
      seen,
      is_kept: self.scene.held_by_serializer.lock().unwrap().is_some(),
      phase: self.in_flight.as_ref().map_or(Phase::Rests, |in_flight| Phase::Cloning(in_flight.call)),
      answer: self.answer,
      answer_in_clone: self.answer_in_clone,
    };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<CloneDriver> for Compared<Observed> {
  fn from_driver(driver: &CloneDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for CloneDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = CloneDriver::new(Rc::clone(&trail));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(100),
      max_steps: Some(10),
      seed: "0x4178".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > 800, "the walks went through {steps} steps");
  assert_eq!(differences, Differences::new(), "the event follows the model during a `Clone`");
}

fn rejects_mutants(mode: ReplayMode) {
  let (_, waits) = replay("mutantStepReadInCloneWaits", mode);
  assert_eq!(
    waits,
    differences_after("mutantReadInCloneWaits", &[("open calls", "2", "1"), ("answer in clone", "Hangs", "Got")])
  );
  let (_, ends) = replay("mutantStepClonePanicEndsTheProcess", mode);
  assert_eq!(
    ends,
    differences_after("mutantClonePanicEndsTheProcess", &[("process", "Ended", "Runs"), ("open calls", "1", "0")])
  );
  let (_, two) = replay("mutantStepTwoActorsGetIt", mode);
  assert_eq!(two, differences_after("mutantTwoActorsGetIt", &[("got", "2", "1"), ("answer", "Got", "Nothing")]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kept_message_clone_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kept_message_clone_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn kept_message_clone_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn kept_message_clone_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
