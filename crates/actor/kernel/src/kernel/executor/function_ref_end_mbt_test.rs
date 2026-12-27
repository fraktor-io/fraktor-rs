// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a function reference of an actor ends (#2370, #2508, #2721), and the replay
//! of `specs/function_ref_end.qnt` on a real [`Executor`].
//!
//! The reference is below the actor `owner` of the system `home`. That actor has
//! started, or its parent will stop before it supervises it. The reference watches the
//! reference `watched`, and the references `first` and `late` can watch it. Those
//! three live in another system, which goes on. A function reference hands every
//! notice on, so a test would see a second one. Both systems have locks of
//! [`SectionLocks`], so a thread of a test can wait before and after every section. In
//! the replay:
//!
//! - `goOn` lets a thread go on until the reference looks different, or to its end if
//!   that was the last step of the thread (`isLast`). The real threads take more
//!   sections than the model says. The tests with every place of a stop cover the
//!   places between those.
//! - The thread `stop` is `WeakActorSystem::remove_function_ref`. The thread
//!   `visitor` stops the owner, which its dispatcher then runs, or lets the parent of an
//!   owner that has not started give it up. Or it does only one thing: `late` watches the
//!   reference, or `first` takes its watch back, or the system is asked to end and its
//!   pools run.
//! - `shutDown` asks the system to end.
//!
//! What is compared is read from the boundary of the reference and from the tables
//! of both systems. `told` counts the `Terminated` that `first` and `late` got.

use alloc::{borrow::ToOwned, format, string::String};
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_with, pooled_executor, HeldPool};
use super::*;
use crate::kernel::actor::{ActorContext, FunctionRef};
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{
  assert_rejects_mutants_at, at_every_place, pick_bool, pick_value, run_mbt, step_by_step, SectionLocks, Steps,
  TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/function_ref_end_impl.qnt";
const SEED: &str = "0x2508";
const SAMPLES: usize = 400;
const STEPS: usize = 9;

/// What the thread `visitor` does. `Swap` is the first step of a stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Visit {
  Swap,
  Watch,
  Unwatch,
  EndSystem,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  open: bool,
  listed: bool,
  holds: bool,
  watched_by: BTreeSet<String>,
  told: BTreeMap<String, i64>,
  owner_told: bool,
  down: bool,
}

/// What a test tells an [`Observer`] to do.
enum Order {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

/// Whose end an [`Observer`] was told, with the two flags of each notice.
type Notices = Arc<Mutex<Vec<(ActorRef, bool, bool)>>>;

/// An actor that writes down the end of what it watches.
struct Observer(Notices);

impl Actor for Observer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ended) = message.downcast_ref::<Terminated>() {
      let notice = (ended.target().clone(), ended.existence_confirmed(), ended.address_terminated());
      self.0.lock().unwrap().push(notice);
    }
    match message.downcast_ref::<Order>() {
      | Some(Order::Watch(target)) => drop(context.watch(target)?),
      | Some(Order::Unwatch(target)) => drop(context.unwatch(target)),
      | None => {},
    }
    Ok(())
  }
}

impl Observer {
  /// Has an actor of the system `other` watch `target`, and returns what it was told.
  fn told_the_end_of(target: &ActorRef, other: &Executor) -> Vec<(ActorRef, bool, bool)> {
    let told = Notices::default();
    let log = Arc::clone(&told);
    let observer = other.try_spawn_user(Props::new(move || Self(Arc::clone(&log))), None).unwrap();
    observer.tell(Order::Watch(target.clone()), observer.no_sender());
    other.run_until_idle();
    let told = told.lock().unwrap().clone();
    told
  }
}

/// The reference, its owner, and the references of the other system.
struct Scene {
  home: Arc<Executor>,
  /// Runs `home`, except for the owner.
  pool: HeldPool,
  owner: ActorRef,
  /// Runs only the owner and its parent.
  owner_pool: HeldPool,
  reference: FunctionRef,
  /// How often the function of the reference ran.
  runs: Arc<AtomicUsize>,
  other: Arc<Executor>,
  other_pool: HeldPool,
  watched: FunctionRef,
  first: FunctionRef,
  late: FunctionRef,
  /// Which reference of the other system was told whose end, in that order.
  told: Arc<Mutex<Vec<(&'static str, ActorRef)>>>,
}

impl Scene {
  /// An owner that `starts` is at rest. The parent of the other kind has been asked to
  /// stop before it made the owner, and its pool holds that run.
  fn new(starts: bool) -> Self {
    let locks = Arc::new(SectionLocks::default());
    let factory = || Arc::clone(&locks) as Arc<dyn LockFactory>;
    let (pool, owner_pool, other_pool) = (HeldPool::default(), HeldPool::default(), HeldPool::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor("owner", Arc::new(owner_pool.clone()), Throughput::new(5));
    let home = executor_with("Home", &Arc::new(ChannelBoundary::new()), dispatchers, factory());
    let other = pooled_executor("Other", &Arc::new(ChannelBoundary::new()), &other_pool, factory());
    let parent = home.try_spawn_user(Props::empty().with_dispatcher("owner"), None).unwrap();
    let other_owner = other.try_spawn_user(Props::empty(), None).unwrap();
    while [&pool, &owner_pool, &other_pool].iter().any(|pool| pool.run_next()) {}
    if !starts {
      home.stop(&parent);
    }
    let props = Props::empty().with_dispatcher("owner");
    let owner = home.try_spawn_child_from_weak(&parent, props, None, SupervisorStrategy::default_strategy()).unwrap();

    let (runs, told) = (Arc::new(AtomicUsize::new(0)), Arc::default());
    let counted = Arc::clone(&runs);
    let reference = home.add_function_ref(&owner, move |_, _| {
      counted.fetch_add(1, Ordering::SeqCst);
    });
    let [watched, first, late] =
      ["watched", "first", "late"].map(|name| Self::observer(&other, &other_owner, name, &told));
    home.function_ref_watch(&reference, &watched.as_actor_ref());
    other.function_ref_watch(&first, &reference.as_actor_ref());
    other.function_ref_watch(&first, &owner);
    while starts && owner_pool.run_next() {}
    let has_started = owner.mailbox_endpoint().expect("owner has mailbox").is_started();
    assert_eq!(has_started, starts, "whether the owner has started");
    Self { home, pool, owner, owner_pool, reference, runs, other, other_pool, watched, first, late, told }
  }

  /// A reference that writes down whose end it is told, and then sends a message to
  /// the one that has ended.
  fn observer(
    other: &Arc<Executor>,
    owner: &ActorRef,
    name: &'static str,
    told: &Arc<Mutex<Vec<(&'static str, ActorRef)>>>,
  ) -> FunctionRef {
    let log = Arc::clone(told);
    other.add_function_ref_with_name(owner, name, move |_, message| {
      if let Some(ended) = message.downcast_ref::<Terminated>() {
        log.lock().unwrap().push((name, ended.target().clone()));
        ended.target().tell("is anybody there?", ended.target().no_sender());
      }
    })
  }

  fn run_all(&self) {
    while [&self.pool, &self.owner_pool, &self.other_pool].iter().any(|pool| pool.run_next()) {}
  }

  /// What `WeakActorSystem::remove_function_ref` does.
  fn remove(&self) -> impl FnOnce() + Send + 'static {
    let (home, owner, reference) = (Arc::clone(&self.home), self.owner.clone(), self.reference.clone());
    move || {
      Executor::lend(&home, |home| home.remove_function_ref(&owner, &reference)).expect("the owner made the reference");
    }
  }

  /// What `ActorContext::try_remove_function_ref` does. It counts in `ended` if it says
  /// that it has ended the reference.
  fn try_remove(&self, ended: &Arc<AtomicUsize>) -> impl FnOnce() + Send + 'static {
    let (home, owner, reference) = (Arc::clone(&self.home), self.owner.clone(), self.reference.as_actor_ref());
    let ended = Arc::clone(ended);
    move || {
      if Executor::lend(&home, |home| home.try_remove_function_ref(&owner, &reference)) {
        ended.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  /// What `WeakActorSystem::try_add_function_ref` does. `taken` gets the reference, if the
  /// owner takes one.
  fn add_another(&self, taken: &Arc<Mutex<Option<FunctionRef>>>) -> impl FnOnce() + Send + 'static {
    let (home, owner, taken) = (Arc::clone(&self.home), self.owner.clone(), Arc::clone(taken));
    move || *taken.lock().unwrap() = home.try_add_function_ref(&owner, "another", |_, _| {})
  }

  /// The stop of the owner, which its dispatcher runs. An owner that has not started
  /// ends in the run of its parent.
  fn end_owner(&self) -> impl FnOnce() + Send + 'static {
    let (home, owner, pool) = (Arc::clone(&self.home), self.owner.clone(), self.owner_pool.clone());
    move || {
      Executor::lend(&home, |home| home.stop(&owner));
      while pool.run_next() {}
    }
  }

  /// The request to end the system, and what its pools do then.
  fn end_system(&self) -> impl FnOnce() + Send + 'static {
    let (home, pool, owner_pool) = (Arc::clone(&self.home), self.pool.clone(), self.owner_pool.clone());
    move || {
      Executor::lend(&home, |home| home.begin_termination());
      while pool.run_next() || owner_pool.run_next() {}
    }
  }

  /// An actor that watches when a test says so, and what it was told.
  fn actor(&self, is_elsewhere: bool) -> (ActorRef, Notices) {
    let told = Notices::default();
    let log = Arc::clone(&told);
    let executor = if is_elsewhere { &self.other } else { &self.home };
    let actor = executor.try_spawn_user(Props::new(move || Observer(Arc::clone(&log))), None).unwrap();
    (actor, told)
  }

  /// Has `actor` do what `order` says.
  fn order(&self, actor: &ActorRef, order: Order) {
    actor.tell(order, actor.no_sender());
    self.run_all();
  }

  /// Returns how often the reference `name` was told the end of `target`.
  fn told(&self, name: &str, target: &ActorRef) -> usize {
    self.told.lock().unwrap().iter().filter(|(told, ended)| *told == name && ended == target).count()
  }

  /// Returns whether `target` of the system `executor` is to tell `watcher` its end.
  fn is_to_tell(_executor: &Executor, target: &FunctionRef, watcher: &ActorRef) -> bool {
    target.as_actor_ref().function_ref_state().is_some_and(|state| state.is_watched_by(watcher))
  }

  /// Returns whether the reference still holds its watch of `target`.
  fn holds(&self, target: &FunctionRef) -> bool {
    Self::is_to_tell(&self.other, target, &self.reference.as_actor_ref())
  }

  fn look(&self) -> ModelState {
    let reference = self.reference.as_actor_ref();
    let watchers = [("first", &self.first), ("late", &self.late)];
    let told = watchers.map(|(name, _)| (name.to_owned(), i64::try_from(self.told(name, &reference)).unwrap()));
    let listed =
      watchers.iter().filter(|(_, watcher)| Self::is_to_tell(&self.home, &self.reference, &watcher.as_actor_ref()));
    ModelState {
      open: !reference.is_terminated(),
      listed: reference.function_ref_state().is_some_and(|state| state.is_live()),
      holds: self.holds(&self.watched),
      watched_by: listed.map(|&(name, _)| name.to_owned()).collect(),
      told: BTreeMap::from(told),
      owner_told: self.told("first", &self.owner) == 1,
      down: self.home.is_terminated(),
    }
  }

  /// Ends the system, and looks at what is left of the reference.
  fn assert_ended_once(&self, when: &str) {
    self.end_system()();
    let ended = self.look();
    assert!(ended.owner_told && ended.down, "the owner and the system have ended: {when}, {ended:?}");
    assert!(!ended.open && !ended.listed && !ended.holds, "nothing is left of the reference: {when}, {ended:?}");
    assert_eq!(ended.watched_by, BTreeSet::new(), "whom the reference is to tell: {when}");
    assert_eq!(ended.told["first"], 1, "how often `first` was told: {when}");
    assert_eq!(self.runs.load(Ordering::SeqCst), 0, "whoever was told finds the function gone: {when}");
  }
}

/// Two threads can stop the same reference: two that remove it, or one that does and
/// the run that ends its owner.
#[test]
fn a_reference_tells_its_end_once_wherever_two_stops_meet() {
  type Stop = fn(&Scene) -> Box<dyn FnOnce() + Send>;
  let remove: Stop = |scene| Box::new(scene.remove());
  let end_owner: Stop = |scene| Box::new(scene.end_owner());
  for (name, starts, stop, second) in [
    ("removed twice", true, remove, remove),
    ("removed", true, remove, end_owner),
    ("ended by its owner", true, end_owner, remove),
    ("removed from an owner that never starts", false, remove, end_owner),
    ("ended by an owner that never starts", false, end_owner, remove),
  ] {
    at_every_place(|place| {
      let scene = Scene::new(starts);
      let is_inside = step_by_step(stop(&scene)).run_around(place, second(&scene));
      scene.assert_ended_once(&format!("{name}, the second stop comes at place {place}"));
      is_inside
    });
  }
}

/// The end of the system waits for nobody who stops a reference.
#[test]
fn a_reference_tells_its_end_wherever_in_its_stop_the_system_is_asked_to_end() {
  for starts in [true, false] {
    at_every_place(|place| {
      let scene = Scene::new(starts);
      let when = format!("at place {place} of the stop, the owner has started: {starts}");
      let end_system = || {
        scene.end_system()();
        assert!(scene.home.is_terminated(), "the system waits {when}");
      };
      let is_inside = step_by_step(scene.remove()).run_around(place, end_system);
      scene.assert_ended_once(&format!("the system ends {when}"));
      is_inside
    });
  }
}

#[test]
fn a_reference_tells_its_end_wherever_in_the_end_of_the_system_it_is_stopped() {
  for starts in [true, false] {
    at_every_place(|place| {
      let scene = Scene::new(starts);
      let when = format!("the stop comes at place {place} of the end, the owner has started: {starts}");
      let is_inside = step_by_step(scene.end_system()).run_around(place, scene.remove());
      assert!(scene.home.is_terminated(), "the system waits, {when}");
      scene.assert_ended_once(&when);
      is_inside
    });
  }
}

/// An actor stops its references and then tells its own end
/// (`dungeon/FaultHandling.scala:259-265`).
#[test]
fn an_owner_tells_its_end_after_all_of_its_references() {
  for starts in [true, false] {
    let scene = Scene::new(starts);
    let second = scene.home.add_function_ref(&scene.owner, |_, _| {}).as_actor_ref();
    scene.other.function_ref_watch(&scene.first, &second);
    scene.end_owner()();
    let ended = [scene.reference.as_actor_ref(), second, scene.owner.clone()];
    let expected = ended.map(|ended| ("first", ended));
    assert_eq!(*scene.told.lock().unwrap(), expected, "the owner has started: {starts}");
  }
}

/// Pekko sends every `Unwatch` before the first notice (`ActorRef.scala:920-927`).
#[test]
fn a_reference_lets_go_of_all_that_it_watches_before_it_tells_anybody() {
  at_every_place(|place| {
    let scene = Scene::new(true);
    scene.home.function_ref_watch(&scene.reference, &scene.late.as_actor_ref());
    let mut stop = step_by_step(scene.remove());
    let is_inside = (0..place).all(|_| stop.next());
    if scene.told("first", &scene.reference.as_actor_ref()) > 0 {
      let held = [&scene.watched, &scene.late].map(|target| scene.holds(target));
      assert_eq!(held, [false; 2], "what the reference holds at place {place} of the stop");
    }
    stop.finish();
    is_inside
  });
}

/// An actor hears of the end with the others or at once, and with the same flags. One
/// that takes its watch back hears nothing, also if the notice is in its mailbox.
#[test]
fn an_actor_that_comes_inside_a_stop_is_told_and_one_that_goes_is_not() {
  for is_elsewhere in [false, true] {
    at_every_place(|place| {
      let scene = Scene::new(true);
      let reference = scene.reference.as_actor_ref();
      let ((comes, told), (goes, not_told)) = (scene.actor(is_elsewhere), scene.actor(is_elsewhere));
      scene.order(&goes, Order::Watch(reference.clone()));
      let visit = || {
        scene.order(&goes, Order::Unwatch(reference.clone()));
        scene.order(&comes, Order::Watch(reference.clone()));
      };
      let is_inside = step_by_step(scene.remove()).run_around(place, visit);
      scene.run_all();
      let when = format!("at place {place} of the stop, elsewhere {is_elsewhere}");
      assert_eq!(*told.lock().unwrap(), [(reference, true, false)], "who comes {when}");
      assert_eq!(*not_told.lock().unwrap(), [], "who goes {when}");
      is_inside
    });
  }
}

/// A callback runs outside every lock, when all have been told. The reference has
/// ended for it too.
#[test]
fn a_callback_at_the_end_of_a_reference_can_come_back_to_it() {
  let scene = Scene::new(true);
  let (reference, owner) = (scene.reference.as_actor_ref(), scene.owner.clone());
  let (home, other) = (Arc::downgrade(&scene.home), Arc::downgrade(&scene.other));
  let (late, ended) = (scene.late.clone(), reference.clone());
  scene.home.on_termination(move |stopped| {
    if stopped == &ended {
      let (home, other) = (home.upgrade().unwrap(), other.upgrade().unwrap());
      home.stop(stopped);
      other.function_ref_watch(&late, stopped);
      home.stop(&owner);
    }
  });
  scene.remove()();
  let told = [("first", reference.clone()), ("late", reference)];
  assert_eq!(*scene.told.lock().unwrap(), told, "who was told when the callback has run");
  scene.assert_ended_once("a callback has stopped it again");
}

/// Pekko's `removeFunctionRef` says whether it has removed the reference
/// (`dungeon/Children.scala:97-113`).
#[test]
fn one_of_two_removals_says_that_it_has_ended_the_reference() {
  at_every_place(|place| {
    let scene = Scene::new(true);
    let ended = Arc::new(AtomicUsize::new(0));
    let is_inside = step_by_step(scene.try_remove(&ended)).run_around(place, scene.try_remove(&ended));
    assert_eq!(ended.load(Ordering::SeqCst), 1, "how many say so, the second one comes at place {place}");
    is_inside
  });
}

/// A new reference would stay for ever, because its owner has just ended all that it
/// has. So the owner takes none, whoever asks for one at the end of the last.
#[test]
fn an_owner_that_ends_its_references_takes_no_other() {
  for starts in [true, false] {
    let scene = Scene::new(starts);
    let (home, owner, last) = (Arc::downgrade(&scene.home), scene.owner.clone(), scene.reference.as_actor_ref());
    let taken = Arc::new(Mutex::new(Vec::new()));
    let answers = Arc::clone(&taken);
    scene.home.on_termination(move |stopped| {
      if stopped == &last {
        let another = home.upgrade().unwrap().try_add_function_ref(&owner, "another", |_, _| {});
        answers.lock().unwrap().push(another.is_some());
      }
    });
    scene.end_owner()();
    assert_eq!(*taken.lock().unwrap(), [false], "whether the owner takes one inside its end, it has started: {starts}");
  }
}

/// Another thread can ask for a reference while the owner ends. The owner refuses it, or
/// it ends the reference with the others.
#[test]
fn an_owner_that_ends_leaves_no_reference_that_another_thread_adds() {
  for (starts, end_is_inside) in [(true, false), (true, true), (false, false), (false, true)] {
    let answers = Mutex::new(BTreeSet::new());
    at_every_place(|place| {
      let scene = Scene::new(starts);
      let taken = Arc::default();
      let is_inside = if end_is_inside {
        step_by_step(scene.add_another(&taken)).run_around(place, scene.end_owner())
      } else {
        step_by_step(scene.end_owner()).run_around(place, scene.add_another(&taken))
      };
      let when = format!("place {place}, the owner has started: {starts}, it ends inside: {end_is_inside}");
      let another = taken.lock().unwrap().as_ref().map(FunctionRef::as_actor_ref);
      assert!(another.iter().all(ActorRef::is_terminated), "the owner leaves a reference: {when}");
      scene.assert_ended_once(&when);
      answers.lock().unwrap().insert(another.is_some());
      is_inside
    });
    assert_eq!(answers.into_inner().unwrap(), BTreeSet::from([false, true]), "the owner takes and refuses");
  }
}

/// The answer to a late `Watch` does not depend on what is left of the system.
#[test]
fn a_reference_answers_a_late_watch_also_when_its_system_is_gone() {
  let (home, other) = (death_watch_executor(), death_watch_executor());
  let owner = home.try_spawn_user(Props::empty(), None).unwrap();
  let reference = home.add_function_ref(&owner, |_, _| {}).as_actor_ref();
  let tables = home.self_shared();
  drop(home);
  assert!(tables.upgrade().is_none(), "nothing is left of the system");
  assert_eq!(Observer::told_the_end_of(&reference, &other), [(reference, true, false)]);
}

struct Replay {
  scene: Scene,
  visit: Visit,
  threads: BTreeMap<String, Steps>,
  seen: ModelState,
}

impl Replay {
  fn new(visit: Visit, starts: bool) -> Self {
    let scene = Scene::new(starts);
    let seen = scene.look();
    Self { scene, visit, threads: BTreeMap::new(), seen }
  }

  /// Looks at the reference again, and returns whether it is different now.
  fn sees_a_change(&mut self) -> bool {
    let seen = self.scene.look();
    mem::replace(&mut self.seen, seen) != self.seen
  }

  /// The stop that the thread `name` goes through.
  fn thread(&mut self, name: &str) -> &mut Steps {
    let scene = &self.scene;
    self.threads.entry(name.to_owned()).or_insert_with(|| match name {
      | "visitor" => step_by_step(scene.end_owner()),
      | _ => step_by_step(scene.remove()),
    })
  }

  fn go_on(&mut self, thread: &str, is_last: bool) {
    let (scene, reference) = (&self.scene, self.scene.reference.as_actor_ref());
    match (thread, self.visit) {
      | ("visitor", Visit::Watch) => drop(scene.other.function_ref_watch(&scene.late, &reference)),
      | ("visitor", Visit::Unwatch) => drop(scene.other.function_ref_unwatch(&scene.first, &reference)),
      | ("visitor", Visit::EndSystem) => scene.end_system()(),
      | _ => {
        // A thread that has just begun may have closed the reference on its way to
        // the first section.
        self.thread(thread);
        while (is_last || !self.sees_a_change()) && self.thread(thread).next() {}
      },
    }
    self.sees_a_change();
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    Ok(replay.seen.clone())
  }
}

impl ReplayDriver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "init" => *self = Self::new(pick_value(step, "visit")?, pick_bool(step, "starts")?),
      | "goOn" => self.go_on(&pick_value::<String>(step, "thread")?, pick_bool(step, "isLast")?),
      | "shutDown" => {
        self.scene.end_system()();
        self.sees_a_change();
      },
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// What a replay is before its first step.
fn nobody() -> Replay {
  Replay::new(Visit::Swap, true)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_end_matches_quint_spec() {
  run_mbt("function_ref_end_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

/// The model still has the reference in the table, and the real one has left it.
fn is_left_in_the_table(model: &ModelState, rust: &ModelState) -> bool {
  model.listed && !rust.listed
}

/// The model still watches, and the real reference has let go.
fn still_holds(model: &ModelState, rust: &ModelState) -> bool {
  model.holds && !rust.holds
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_end_rejects_each_mutant() {
  // `shutDown` only ends the system, so each of them shows after a `goOn`.
  assert_rejects_mutants_at(
    "function_ref_end_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "function-goes-on",
        from: "open' = (open and now != Swap and not(endsAll))",
        to: "open' = (open and not(endsAll))",
        differs: |model, rust| model.open && !rust.open,
      },
      Mutant {
        name: "stays-in-the-table",
        from: "listed' = (listed and not(takes))",
        to: "listed' = listed",
        differs: is_left_in_the_table,
      },
      Mutant {
        name: "looks-in-one-section-and-takes-in-the-next",
        from: "val takes = now == Take or endsAll",
        to: "val takes = now == Release or endsAll",
        differs: is_left_in_the_table,
      },
      Mutant {
        name: "keeps-what-it-watches",
        from: "holds' = (holds and now != Release and not(endsAll))",
        to: "holds' = (holds and not(endsAll))",
        differs: still_holds,
      },
      Mutant { name: "tells-before-it-lets-go", from: "| Take => Release", to: "| Take => Tell", differs: still_holds },
      Mutant {
        name: "keeps-who-takes-the-watch-back",
        from: "| Unwatch => watchedBy.exclude(Set(\"first\"))",
        to: "| Unwatch => watchedBy",
        differs: |model, rust| model.watched_by.contains("first") && !rust.watched_by.contains("first"),
      },
      Mutant {
        name: "answers-when-only-the-function-is-gone",
        from: "| Watch => if (listed) Set() else Set(\"late\")",
        to: "| Watch => if (open) Set() else Set(\"late\")",
        differs: |model, rust| model.told["late"] > rust.told["late"],
      },
      Mutant {
        name: "gives-a-late-watch-no-answer",
        from: "| Watch => if (listed) Set() else Set(\"late\")",
        to: "| Watch => Set()",
        differs: |model, rust| model.told["late"] < rust.told["late"],
      },
      Mutant {
        name: "refuses-a-watch-when-only-the-function-is-gone",
        from: "| Watch => if (listed) watchedBy.union(Set(\"late\")) else watchedBy",
        to: "| Watch => if (open) watchedBy.union(Set(\"late\")) else watchedBy",
        differs: |model, rust| !model.watched_by.contains("late") && rust.watched_by.contains("late"),
      },
      Mutant {
        name: "lists-a-late-watch",
        from: "| Watch => if (listed) watchedBy.union(Set(\"late\")) else watchedBy",
        to: "| Watch => watchedBy.union(Set(\"late\"))",
        differs: |model, rust| model.watched_by.contains("late") && !rust.watched_by.contains("late"),
      },
      Mutant {
        name: "owner-that-never-starts-leaves-its-references",
        from: "\"visitor\" -> visit)",
        to: "\"visitor\" -> if (starts or visit != Swap) visit else Leave)",
        differs: is_left_in_the_table,
      },
      Mutant {
        name: "owner-tells-its-end-first",
        from: "(now == Leave and thread == \"visitor\")",
        to: "(places.get(thread) == Swap and thread == \"visitor\")",
        differs: |model, rust| model.owner_told && !rust.owner_told,
      },
      Mutant {
        name: "end-of-the-system-leaves-a-stop-to-its-thread",
        from: "val endsAll = now == EndSystem and listed",
        to: "val endsAll = now == EndSystem and open",
        differs: is_left_in_the_table,
      },
      Mutant {
        name: "system-waits-for-the-thread-of-a-stop",
        from: "down' = (down or now == EndSystem)",
        to: "down' = (down or (now == EndSystem and places.get(\"stop\") == Over))",
        differs: |model, rust| !model.down && rust.down,
      },
    ]
    .map(|mutant| (mutant, "goOn")),
    nobody,
  );
}
