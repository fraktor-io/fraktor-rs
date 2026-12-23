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

//! How a function reference ends that has something below it (#2370), and the
//! replay of `specs/function_ref_end.qnt` on a real [`Executor`].
//!
//! A thread of the model that stops something is a real thread. It waits before
//! each section of the lock of the executor's tables, so whatever the others do
//! in between happens on the real code. The threads are:
//!
//! - `stop`, and `visitor` when it stops too: `ActorSystem::stop` of the
//!   reference `outer`.
//! - `a`: the actor is stopped, and its dispatcher runs it.
//! - `inner`: the reference is stopped, and so is the actor `b` below it, which
//!   its dispatcher runs. So `inner` never ends inside the stop of `outer`.
//! - `visitor` otherwise: the actor `late` watches `outer`, or the actor `first`
//!   takes its watch back, or the system is asked to end and its pool runs. In
//!   the last case both actors live in systems of their own, as the end of the
//!   system stops the actors below `/user` first.
//!
//! `goOn` lets a thread go on until `outer` looks different. The last section of
//! a thread in the model (`isLast`) lets it come to its end. The real threads take
//! the lock more often than the model says. The tests with every place of the stop
//! cover the places between those sections. `shutDown` asks the system to end.
//!
//! The phase is read from the tables: the live references, the waiting list and
//! its mark. A reference that has left the waiting list has ended, also while
//! nobody has been told yet. `watchedBy` is the list of those it is to tell, and
//! `told` counts the `Terminated` that the real watchers got.

use alloc::{borrow::ToOwned, format, string::String};
use core::cell::Cell;
use std::io;

use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_with, pooled_executor, HeldPool};
use super::*;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{
  assert_rejects_mutants, pick_bool, pick_value, run_mbt, SectionLocks, Sections, StdLockFactory, Steps, TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/function_ref_end.qnt";
const SEED: &str = "0x2370";
const SAMPLES: usize = 400;
const STEPS: usize = 10;

/// What the part `name` is below: `inner` for the actor `b`, or else `outer`.
fn above(name: &str) -> &'static str {
  if name == "b" {
    "inner"
  } else {
    "outer"
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Live,
  Closed,
  Asked,
  Ended,
}

/// What the thread `visitor` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Visit {
  Close,
  Watch,
  Unwatch,
  EndSystem,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: Phase,
  left: BTreeSet<String>,
  watched_by: BTreeSet<String>,
  told: BTreeMap<String, i64>,
  down: bool,
}

/// What a test tells a [`Watcher`] to do.
enum Order {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

/// Writes down whose `Terminated` it got.
struct Observer(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for Observer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ended) = message.downcast_ref::<Terminated>() {
      self.0.lock().unwrap().push(ended.target().clone());
    }
    match message.downcast_ref::<Order>() {
      | Some(Order::Watch(target)) => drop(context.watch(target)),
      | Some(Order::Unwatch(target)) => drop(context.unwatch(target)),
      | None => {},
    }
    Ok(())
  }
}

/// An actor of `executor`, on `pool`, that watches when a test says so.
struct Watcher {
  /// Keeps the system of the actor, which nobody else holds if it is `elsewhere`.
  _executor: Arc<Executor>,
  pool: HeldPool,
  actor: ActorRef,
  told: Arc<Mutex<Vec<ActorRef>>>,
}

impl Watcher {
  fn new(executor: Arc<Executor>, pool: HeldPool) -> Self {
    let told = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&told);
    let actor = executor.try_spawn_user(Props::new(move || Observer(Arc::clone(&log))), None).unwrap();
    while pool.run_next() {}
    Self { _executor: executor, pool, actor, told }
  }

  /// A watcher in a system of its own.
  fn elsewhere() -> Self {
    let pool = HeldPool::default();
    let boundary = Arc::new(ChannelBoundary::new());
    Self::new(pooled_executor("Elsewhere", &boundary, &pool, Arc::new(StdLockFactory)), pool)
  }

  fn obey(&self, order: Order) {
    self.actor.tell(order, self.actor.no_sender());
    while self.pool.run_next() {}
  }

  fn watch(&self, target: &ActorRef) {
    self.obey(Order::Watch(target.clone()));
  }

  fn unwatch(&self, target: &ActorRef) {
    self.obey(Order::Unwatch(target.clone()));
  }

  /// Returns how often the watcher was told the end of `target`.
  fn told(&self, target: &ActorRef) -> usize {
    while self.pool.run_next() {}
    self.told.lock().unwrap().iter().filter(|&ended| ended == target).count()
  }
}

/// Starts the actor `name` below `parent` as `WeakActorSystem::spawn_child`
/// does, the only way to an actor below a function reference.
fn start(executor: &Arc<Executor>, parent: &ActorRef, name: &str) -> Result<ActorRef, ActorCreationError> {
  let props = Props::empty().with_dispatcher(&format!("pool-{name}"));
  let strategy = SupervisorStrategy::default_strategy();
  Executor::lend(executor, |executor| executor.try_spawn_child_from_weak(parent, props, Some(name), strategy))
}

/// The function reference `outer` and what is below it: actors, and the
/// reference `inner` that it owns.
struct Family {
  executor: Arc<Executor>,
  /// The sections of the lock of the executor's tables.
  tables: Arc<Sections>,
  references: BTreeMap<String, ActorRef>,
  /// The actors, each with a pool that runs nobody else.
  actors: BTreeMap<String, (ActorRef, HeldPool)>,
  /// Runs the actor that `start_late` starts.
  late_pool: HeldPool,
  /// Runs the watchers in the system, and what the end of the system hands over.
  pool: HeldPool,
  /// Watches every reference from the start.
  watcher: Watcher,
}

impl Family {
  fn new<'a>(parts: impl IntoIterator<Item = &'a str>) -> Self {
    Self::watched_from(false, parts)
  }

  /// A family whose watcher is in another system if it is `elsewhere`.
  fn watched_from<'a>(elsewhere: bool, parts: impl IntoIterator<Item = &'a str>) -> Self {
    let (owned, actors): (Vec<&str>, Vec<&str>) = parts.into_iter().partition(|&part| part == "inner");
    let pools: Vec<(&str, HeldPool)> = actors.into_iter().map(|actor| (actor, HeldPool::default())).collect();
    let late = ("late", HeldPool::default());
    let dispatchers = pools.iter().chain([&late]).fold(Dispatchers::with_defaults(), |dispatchers, (actor, pool)| {
      dispatchers.with_executor(&format!("pool-{actor}"), Arc::new(pool.clone()), Throughput::new(5))
    });
    let (locks, pool) = (Arc::new(SectionLocks::default()), HeldPool::default());
    let dispatchers = dispatchers.with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
    let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_with("FunctionRefEnd", &boundary, dispatchers, factory);

    let outer = executor.function_ref("outer", |_: Option<&ActorRef>, _: Message| {});
    let mut references = BTreeMap::from([("outer".to_owned(), outer.clone())]);
    for name in owned {
      references.insert(name.to_owned(), executor.add_function_ref(&outer, |_, _| {}).as_actor_ref());
    }
    let mut actors = BTreeMap::new();
    for (name, pool) in pools {
      let actor = start(&executor, &references[above(name)], name).expect("a live reference takes a child");
      while pool.run_next() {}
      actors.insert(name.to_owned(), (actor, pool));
    }

    let watcher = Self::watcher_of(&executor, &pool, elsewhere);
    for reference in references.values() {
      watcher.watch(reference);
    }
    let tables = locks.taken_by(|| executor.inner.with(|_| ()));
    Self { executor, tables, references, actors, late_pool: late.1, pool, watcher }
  }

  fn watcher_of(executor: &Arc<Executor>, pool: &HeldPool, elsewhere: bool) -> Watcher {
    if elsewhere {
      Watcher::elsewhere()
    } else {
      Watcher::new(Arc::clone(executor), pool.clone())
    }
  }

  /// One more watcher, in this system or in one of its own.
  fn another_watcher(&self, elsewhere: bool) -> Watcher {
    Self::watcher_of(&self.executor, &self.pool, elsewhere)
  }

  /// The end of `name`: a reference is stopped, an actor is stopped and runs.
  fn end(&self, name: &str) -> impl FnOnce() + Send + 'static {
    let executor = Arc::clone(&self.executor);
    let actor = self.actors.get(name).cloned();
    let target = actor.as_ref().map_or_else(|| self.references[name].clone(), |(actor, _)| actor.clone());
    move || {
      Executor::lend(&executor, |executor| executor.stop(&target));
      while actor.as_ref().is_some_and(|(_, pool)| pool.run_next()) {}
    }
  }

  /// The start of one more actor below `outer`. `started` gets the actor if it
  /// is not refused.
  fn start_late(&self, started: &Arc<Mutex<Option<ActorRef>>>) -> impl FnOnce() + Send + 'static {
    let (executor, outer, started) =
      (Arc::clone(&self.executor), self.references["outer"].clone(), Arc::clone(started));
    move || *started.lock().unwrap() = start(&executor, &outer, "late").ok()
  }

  fn told(&self, reference: &str) -> usize {
    self.watcher.told(&self.references[reference])
  }

  /// Returns whether `outer` is to tell `watcher` its end.
  fn is_to_tell(&self, watcher: &Watcher) -> bool {
    let outer = &self.references["outer"];
    let listed = |(held, told): &(ActorRef, ActorRef)| held == outer && told == &watcher.actor;
    self.executor.inner.with(|s| s.non_cell_watched_by.iter().any(listed))
  }

  /// Runs every actor that has been asked to do something.
  fn run_actors(&self) {
    while self.actors.values().any(|(_, pool)| pool.run_next()) {}
  }

  /// Reads `outer` from the tables, and what `late` and the watcher from the
  /// start got.
  fn look(&self, late: &Watcher) -> ModelState {
    let outer = &self.references["outer"];
    let watchers = [("first", &self.watcher), ("late", late)];
    let told = watchers.map(|(name, watcher)| (name.to_owned(), i64::try_from(watcher.told(outer)).unwrap()));
    let listed = watchers.iter().filter(|(_, watcher)| self.is_to_tell(watcher));
    let watched_by = listed.map(|&(name, _)| name.to_owned()).collect();
    let down = self.has_shut_down();
    self.executor.inner.with(|s| {
      let children = s.parent_entry(outer);
      let actors = self.actors.iter().filter(|(_, (actor, _))| children.is_some_and(|entry| entry.holds(actor)));
      let owned = self.references.iter().filter(|(_, held)| {
        s.function_parents.iter().any(|(reference_held, owner)| reference_held == *held && owner == outer)
      });
      let left = actors.map(|(part, _)| part).chain(owned.map(|(part, _)| part)).cloned().collect();
      let waiting = s.waiting_function_refs.iter().find(|waiting| &waiting.reference == outer);
      let phase = match waiting.map(|waiting| waiting.has_asked) {
        | Some(true) => Phase::Asked,
        | Some(false) => Phase::Closed,
        | None if s.function_refs.contains(outer) => Phase::Live,
        | None => Phase::Ended,
      };
      ModelState { phase, left, watched_by, told: BTreeMap::from(told), down }
    })
  }

  /// The request to end the system, and what its pool does then.
  fn end_system(&self) -> impl FnOnce() + Send + 'static {
    let (executor, pool) = (Arc::clone(&self.executor), self.pool.clone());
    move || {
      Executor::lend(&executor, |executor| executor.begin_termination());
      while pool.run_next() {}
    }
  }

  /// Runs the pool until it has nothing to do, and returns whether the system
  /// has ended. It asks the system for nothing, which would move the end on.
  fn has_shut_down(&self) -> bool {
    while self.pool.run_next() {}
    self.executor.is_terminated()
  }

  /// Runs the actors that have been asked to stop, and looks at every end.
  fn assert_ended_once(&self, when: &str) {
    self.run_actors();
    for (name, reference) in &self.references {
      assert!(self.executor.is_actor_terminated(reference), "{name} has not ended: {when}");
      assert_eq!(self.told(name), 1, "how often the watcher of {name} was told: {when}");
    }
    assert_eq!(self.watcher.told.lock().unwrap().last(), Some(&self.references["outer"]), "what is told last: {when}");
    self.end_system()();
    assert!(self.has_shut_down(), "the system has not ended: {when}");
  }
}

/// Starts `work` and runs all of `other` before the section with the number
/// `place` of it. Returns whether there is such a section.
fn run_inside(family: &Family, work: impl FnOnce() + Send + 'static, other: impl FnOnce(), place: usize) -> bool {
  let mut work = family.tables.step_by_step(work);
  let is_inside = (0..place).all(|_| work.next());
  other();
  work.finish();
  is_inside
}

/// Runs `test` for every place inside a work, and once for a place after it.
fn at_every_place(test: impl Fn(usize) -> bool) {
  let places = (0..).take_while(|&place| test(place)).count();
  assert!(places > 0, "the work takes the lock");
}

#[test]
fn a_reference_ends_wherever_in_its_stop_the_last_part_ends() {
  for parts in [&["a"][..], &["inner"], &["inner", "b"]] {
    let last = parts[parts.len() - 1];
    at_every_place(|place| {
      let family = Family::new(parts.iter().copied());
      let is_inside = run_inside(&family, family.end("outer"), family.end(last), place);
      family.assert_ended_once(&format!("{last} ends before section {place} of the stop"));
      is_inside
    });
  }
}

#[test]
fn a_reference_ends_wherever_in_the_end_of_its_last_part_it_is_stopped() {
  for parts in [&["a"][..], &["inner"], &["inner", "b"]] {
    let last = parts[parts.len() - 1];
    at_every_place(|place| {
      let family = Family::new(parts.iter().copied());
      let is_inside = run_inside(&family, family.end(last), family.end("outer"), place);
      family.assert_ended_once(&format!("the stop comes before section {place} of the end of {last}"));
      is_inside
    });
  }
}

#[test]
fn a_reference_waits_for_the_second_part_wherever_in_its_stop_the_first_one_ends() {
  for (first, parts) in [("a", &["a", "c"][..]), ("a", &["a", "inner", "b"]), ("b", &["a", "inner", "b"])] {
    at_every_place(|place| {
      let family = Family::new(parts.iter().copied());
      let is_inside = run_inside(&family, family.end("outer"), family.end(first), place);
      let when = format!("{first} of {parts:?} ends before section {place} of the stop");
      assert!(!family.executor.is_actor_terminated(&family.references["outer"]), "a part is left: {when}");
      assert_eq!(family.told("outer"), 0, "a part is left: {when}");
      family.assert_ended_once(&when);
      is_inside
    });
  }
}

#[test]
fn a_reference_waits_for_a_child_wherever_in_its_stop_it_is_started() {
  for parts in [&[][..], &["a"]] {
    let (taken, refused) = (Cell::new(0), Cell::new(0));
    at_every_place(|place| {
      let (family, started) = (Family::new(parts.iter().copied()), Arc::default());
      let is_inside = run_inside(&family, family.end("outer"), family.start_late(&started), place);
      let when = format!("a child is started before section {place} of the stop, beside {parts:?}");
      family.run_actors();
      if let Some(child) = started.lock().unwrap().take() {
        taken.set(taken.get() + 1);
        assert!(!family.executor.is_actor_terminated(&family.references["outer"]), "the child is left: {when}");
        while family.late_pool.run_next() {}
        assert!(family.executor.is_actor_terminated(&child), "the child has not ended: {when}");
      } else {
        refused.set(refused.get() + 1);
      }
      family.assert_ended_once(&when);
      is_inside
    });
    assert!(taken.get() > 0 && refused.get() > 0, "taken {taken:?}, refused {refused:?}, beside {parts:?}");
  }
}

/// A child that has not started yet when the reference asks is not waited for,
/// as below an actor (`dungeon/Children.scala:132-145`).
#[test]
fn a_reference_ends_wherever_in_the_start_of_a_child_it_is_stopped() {
  for parts in [&[][..], &["a"]] {
    at_every_place(|place| {
      let (family, started) = (Family::new(parts.iter().copied()), Arc::default());
      let is_inside = run_inside(&family, family.start_late(&started), family.end("outer"), place);
      let when = format!("the stop comes before section {place} of the start of a child, beside {parts:?}");
      while family.late_pool.run_next() {}
      if let Some(child) = started.lock().unwrap().take() {
        assert!(family.executor.is_actor_terminated(&child), "the child has not ended: {when}");
      }
      family.assert_ended_once(&when);
      is_inside
    });
  }
}

#[test]
fn a_reference_ends_when_its_actor_runs_inside_the_stop() {
  for parts in [&["a"][..], &["inner", "b"]] {
    let family = Family::new(parts.iter().copied());
    let (_, pool) = &family.actors[parts[parts.len() - 1]];
    pool.run_next_at_once();
    family.end("outer")();
    family.assert_ended_once("the dispatcher runs the actor at once");
  }
}

/// Whoever watches the reference is told once, after its last part has ended,
/// wherever in the stop they come. Whoever goes in there is told nothing.
#[test]
fn a_reference_tells_who_comes_inside_its_stop_and_not_who_goes() {
  for is_elsewhere in [false, true] {
    at_every_place(|place| {
      let family = Family::new(["a"]);
      let outer = &family.references["outer"];
      let (comes, goes) = (family.another_watcher(is_elsewhere), family.another_watcher(is_elsewhere));
      goes.watch(outer);
      let visit = || {
        comes.watch(outer);
        goes.unwatch(outer);
      };
      let is_inside = run_inside(&family, family.end("outer"), visit, place);
      let when = format!("they come and go before section {place} of the stop, elsewhere {is_elsewhere}");
      assert_eq!(comes.told(outer), 0, "a part is left: {when}");
      assert!(family.is_to_tell(&comes), "who comes is on the list: {when}");
      assert!(!family.is_to_tell(&goes), "who goes is off the list: {when}");
      family.assert_ended_once(&when);
      assert_eq!((comes.told(outer), goes.told(outer)), (1, 0), "who comes and who goes: {when}");
      is_inside
    });
  }
}

/// Runs `test` with every set of parts, and with a watcher in another system.
/// Afterwards the watcher has been told once, and the system has ended without
/// another call into it.
fn assert_told_before_the_system_ends(test: impl Fn(&Family, usize) -> bool) {
  for parts in [&[][..], &["a"], &["inner"], &["inner", "b"]] {
    at_every_place(|place| {
      let family = Family::watched_from(true, parts.iter().copied());
      let is_inside = test(&family, place);
      family.run_actors();
      assert_eq!(family.told("outer"), 1, "how often the watcher was told: place {place}, above {parts:?}");
      assert!(family.has_shut_down(), "nobody goes on with the end of the system: place {place}, above {parts:?}");
      is_inside
    });
  }
}

/// The system does not end over a reference that waits, and ends after it.
#[test]
fn a_reference_tells_its_end_wherever_in_its_stop_the_system_is_asked_to_end() {
  assert_told_before_the_system_ends(|family, place| {
    let end_system = || {
      family.end_system()();
      family.run_actors();
      family.has_shut_down();
    };
    run_inside(family, family.end("outer"), end_system, place)
  });
}

#[test]
fn a_reference_tells_its_end_wherever_in_the_end_of_the_system_it_is_stopped() {
  assert_told_before_the_system_ends(|family, place| {
    run_inside(family, family.end_system(), family.end("outer"), place)
  });
}

struct Replay {
  family: Family,
  late: Watcher,
  visit: Visit,
  threads: BTreeMap<String, Steps>,
  seen: ModelState,
}

impl Replay {
  fn new(parts: &BTreeSet<String>, visit: Visit) -> Self {
    let below_inner = parts.contains("inner").then_some("b");
    let elsewhere = visit == Visit::EndSystem;
    let family = Family::watched_from(elsewhere, parts.iter().map(String::as_str).chain(below_inner));
    let late = family.another_watcher(elsewhere);
    let seen = family.look(&late);
    Self { family, late, visit, threads: BTreeMap::new(), seen }
  }

  /// Looks at `outer` again, and returns whether it is different now.
  fn sees_a_change(&mut self) -> bool {
    let seen = self.family.look(&self.late);
    mem::replace(&mut self.seen, seen) != self.seen
  }

  fn thread(&mut self, name: &str) -> &mut Steps {
    let parts: &[&str] = match name {
      | "stop" | "visitor" => &["outer"],
      | "inner" => &["inner", "b"],
      | actor => &[actor],
    };
    let family = &self.family;
    self.threads.entry(name.to_owned()).or_insert_with(|| {
      let ends: Vec<_> = parts.iter().map(|part| family.end(part)).collect();
      family.tables.step_by_step(move || ends.into_iter().for_each(|end| end()))
    })
  }

  fn go_on(&mut self, thread: &str, is_last: bool) {
    let outer = &self.family.references["outer"];
    match (thread, self.visit) {
      | ("visitor", Visit::Watch) => self.late.watch(outer),
      | ("visitor", Visit::Unwatch) => self.family.watcher.unwatch(outer),
      | ("visitor", Visit::EndSystem) => self.family.end_system()(),
      | _ => while self.thread(thread).next() && (is_last || !self.sees_a_change()) {},
    }
    self.sees_a_change();
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    Ok(replay.seen.clone())
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    match step.action_taken.as_str() {
      | "init" => *self = Self::new(&pick_value(step, "parts")?, pick_value(step, "visit")?),
      | "goOn" => self.go_on(&pick_value::<String>(step, "thread")?, pick_bool(step, "isLast")?),
      | "shutDown" => {
        self.family.end_system()();
        self.sees_a_change();
      },
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }
}

/// What a replay is before its first step.
fn nobody() -> Replay {
  Replay::new(&BTreeSet::new(), Visit::Close)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_end_matches_quint_spec() {
  run_mbt("function_ref_end_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

/// Whether the model leaves the reference behind, which waits for nothing,
/// while the real one has ended.
fn is_left_behind(model: &ModelState, rust: &ModelState) -> bool {
  model.phase == Phase::Asked && model.left.is_empty() && rust.phase == Phase::Ended
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_end_rejects_each_mutant() {
  assert_rejects_mutants(
    "function_ref_end_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant { name: "stop-does-not-look-again", from: "| Ask => Look", to: "| Ask => Over", differs: is_left_behind },
      Mutant {
        name: "last-part-does-not-look",
        from: "val looks = section == Look or section == Leave",
        to: "val looks = section == Look",
        differs: is_left_behind,
      },
      Mutant {
        name: "ends-before-the-stop-has-asked",
        from: "looks and phase == Asked",
        to: "looks and phase != Ended",
        differs: |model, rust| model.phase == Phase::Ended && matches!(rust.phase, Phase::Live | Phase::Closed),
      },
      Mutant {
        name: "ends-with-a-part-left",
        from: "phase == Asked and rest == Set()",
        to: "phase == Asked and rest.size() <= 1",
        differs: |model, rust| model.phase == Phase::Ended && !model.left.is_empty() && rust.phase == Phase::Asked,
      },
      Mutant {
        name: "stays-on-the-list-when-it-ends",
        from: "| _ => if (ends) Ended else phase",
        to: "| _ => phase",
        differs: is_left_behind,
      },
      Mutant {
        name: "is-on-no-list-until-it-has-asked",
        from: "val isOpen = phase != Ended",
        to: "val isOpen = phase != Ended and phase != Closed",
        differs: |model, rust| {
          model.phase == Phase::Closed
            && (model.told["late"] > rust.told["late"] || model.watched_by.len() > rust.watched_by.len())
        },
      },
      Mutant {
        name: "keeps-who-takes-the-watch-back",
        from: "| Unwatch => if (isOpen) watchedBy.exclude(Set(\"first\")) else watchedBy",
        to: "| Unwatch => watchedBy",
        differs: |model, rust| model.watched_by.contains("first") && rust.watched_by.is_empty(),
      },
      Mutant {
        name: "leaves-the-end-of-the-system",
        from: "| GoOn => true",
        to: "| GoOn => false",
        differs: |model, rust| !model.down && rust.down,
      },
      Mutant {
        name: "system-does-not-wait-for-the-reference",
        from: "| EndSystem => phase == Ended and",
        to: "| EndSystem => phase != Ended or",
        differs: |model, rust| model.down && !rust.down,
      },
    ],
    nobody,
  );
}
