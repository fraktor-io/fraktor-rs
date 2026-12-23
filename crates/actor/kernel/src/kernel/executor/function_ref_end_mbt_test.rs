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
//! Every thread of the model is a real thread. It waits before each section of
//! the lock of the executor's tables, so whatever the others do in between
//! happens on the real code. The threads are:
//!
//! - `stop`, `again`: `ActorSystem::stop` of the reference `outer`.
//! - `a`: the actor is stopped, and its dispatcher runs it.
//! - `inner`: the reference is stopped, and so is the actor `b` below it, which
//!   its dispatcher runs. So `inner` never ends inside the stop of `outer`.
//!
//! `goOn` lets a thread go on until `outer` looks different. A section of the
//! model that changes nothing (not `seen`) is the last one of its thread, so
//! there the thread comes to its end, and `outer` must look the same. The real
//! threads take the lock more often than the model says. The tests with every
//! place of the stop cover the places between those sections. `shutDown` lets
//! every thread come to its end, and then ends the system.
//!
//! The phase is read from the tables: the live references, the waiting list, and
//! the mark in the table of the children. A reference that has left the waiting
//! list has ended, also while nobody has been told yet. `told` counts the
//! `Terminated` that a real watcher got.

use alloc::{borrow::ToOwned, format, string::String};
use core::cell::Cell;
use std::io;

use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_with, HeldPool};
use super::*;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::{Dispatchers, Throughput};
use crate::kernel::tests::{
  assert_rejects_mutants, pick_bool, pick_value, run_mbt, SectionLocks, Sections, Steps, TraceMutant,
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
  Recorded,
  Asked,
  Ended,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
  phase: Phase,
  left: BTreeSet<String>,
  told: i64,
  down: bool,
}

/// Counts the `Terminated` of each reference it watches.
struct Watcher {
  references: BTreeMap<String, ActorRef>,
  told: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for reference in self.references.values() {
      context.watch(reference);
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ended) = message.downcast_ref::<Terminated>() {
      self.told.lock().unwrap().push(ended.target().clone());
    }
    Ok(())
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
  /// Runs the watcher.
  pool: HeldPool,
  references: BTreeMap<String, ActorRef>,
  /// The actors, each with a pool that runs nobody else.
  actors: BTreeMap<String, (ActorRef, HeldPool)>,
  /// Runs the actor that `start_late` starts.
  late_pool: HeldPool,
  told: Arc<Mutex<Vec<ActorRef>>>,
}

impl Family {
  fn new<'a>(parts: impl IntoIterator<Item = &'a str>) -> Self {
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

    let told = Arc::new(Mutex::new(Vec::new()));
    let (watched, log) = (references.clone(), Arc::clone(&told));
    let watcher = move || Watcher { references: watched.clone(), told: Arc::clone(&log) };
    executor.try_spawn_user(Props::new(watcher), None).unwrap();
    while pool.run_next() {}
    let tables = locks.taken_by(|| executor.inner.with(|_| ()));
    Self { executor, tables, pool, references, actors, late_pool: late.1, told }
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
    while self.pool.run_next() {}
    self.told.lock().unwrap().iter().filter(|&ended| ended == &self.references[reference]).count()
  }

  /// Reads `outer` from the tables. `was_listed` says whether it has been on the
  /// waiting list before.
  fn look(&self, was_listed: bool) -> ModelState {
    let told = i64::try_from(self.told("outer")).unwrap();
    let outer = &self.references["outer"];
    self.executor.inner.with(|s| {
      let children = s.parent_entry(outer);
      let actors = self.actors.iter().filter(|(_, (actor, _))| children.is_some_and(|entry| entry.holds(actor)));
      let owned = self.references.iter().filter(|(_, held)| {
        s.function_parents.iter().any(|(reference_held, owner)| reference_held == *held && owner == outer)
      });
      let left = actors.map(|(part, _)| part).chain(owned.map(|(part, _)| part)).cloned().collect();
      let phase = if s.function_refs.contains(outer) {
        Phase::Live
      } else if !s.waiting_function_refs.contains(outer) {
        if was_listed {
          Phase::Ended
        } else {
          Phase::Closed
        }
      } else if children.is_none_or(ParentEntry::is_terminating) {
        Phase::Asked
      } else {
        Phase::Recorded
      };
      ModelState { phase, left, told, down: self.executor.is_terminated() }
    })
  }

  fn shut_down(&self) -> bool {
    Executor::lend(&self.executor, |executor| executor.begin_termination());
    while self.pool.run_next() {}
    self.executor.is_terminated()
  }

  /// Runs the actors that have been asked to stop, and looks at every end.
  fn assert_ended_once(&self, when: &str) {
    while self.actors.values().any(|(_, pool)| pool.run_next()) {}
    for (name, reference) in &self.references {
      assert!(self.executor.is_actor_terminated(reference), "{name} has not ended: {when}");
      assert_eq!(self.told(name), 1, "how often the watcher of {name} was told: {when}");
    }
    assert_eq!(self.told.lock().unwrap().last(), Some(&self.references["outer"]), "what is told last: {when}");
    assert!(self.shut_down(), "the system has not ended: {when}");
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
      while family.actors.values().any(|(_, pool)| pool.run_next()) {}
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

struct Replay {
  family: Family,
  threads: BTreeMap<String, Steps>,
  seen: ModelState,
}

impl Replay {
  fn new(parts: &BTreeSet<String>) -> Self {
    let below_inner = parts.contains("inner").then_some("b");
    let family = Family::new(parts.iter().map(String::as_str).chain(below_inner));
    let seen = family.look(false);
    Self { family, threads: BTreeMap::new(), seen }
  }

  /// Looks at `outer` again, and returns whether it is different now.
  fn sees_a_change(&mut self) -> bool {
    let was_listed = !matches!(self.seen.phase, Phase::Live | Phase::Closed);
    let seen = self.family.look(was_listed);
    mem::replace(&mut self.seen, seen) != self.seen
  }

  fn thread(&mut self, name: &str) -> &mut Steps {
    let parts: &[&str] = match name {
      | "stop" | "again" => &["outer"],
      | "inner" => &["inner", "b"],
      | actor => &[actor],
    };
    let family = &self.family;
    self.threads.entry(name.to_owned()).or_insert_with(|| {
      let ends: Vec<_> = parts.iter().map(|part| family.end(part)).collect();
      family.tables.step_by_step(move || ends.into_iter().for_each(|end| end()))
    })
  }

  fn go_on(&mut self, thread: &str, seen: bool) {
    while self.thread(thread).next() && !(seen && self.sees_a_change()) {}
    self.sees_a_change();
  }

  fn shut_down(&mut self) {
    for (_, thread) in mem::take(&mut self.threads) {
      thread.finish();
    }
    self.family.shut_down();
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
      | "init" => *self = Self::new(&pick_value(step, "parts")?),
      | "goOn" => self.go_on(&pick_value::<String>(step, "thread")?, pick_bool(step, "seen")?),
      | "shutDown" if self.seen.down => {},
      | "shutDown" => self.shut_down(),
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_end_matches_quint_spec() {
  run_mbt("function_ref_end_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, Replay::new(&BTreeSet::new()));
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
        differs: |model, rust| {
          model.phase == Phase::Ended && matches!(rust.phase, Phase::Live | Phase::Closed | Phase::Recorded)
        },
      },
      Mutant {
        name: "ends-with-a-part-left",
        from: "phase == Asked and rest == Set()",
        to: "phase == Asked and rest.size() <= 1",
        differs: |model, rust| model.phase == Phase::Ended && !model.left.is_empty() && rust.phase == Phase::Asked,
      },
      Mutant {
        name: "everyone-who-looks-tells-the-end",
        from: "| _ => if (ends) Tell else Over",
        to: "| _ => if (now == Ended) Tell else Over",
        differs: |model, rust| model.told > rust.told,
      },
    ],
    || Replay::new(&BTreeSet::new()),
  );
}
