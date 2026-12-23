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

//! How the stop of a guardian ends the system (#2543, #2656), and the replay of
//! `specs/guardian_stop.qnt` on a real [`Executor`].
//!
//! The system runs on a pool whose tickets the test hands out, and the actor below
//! `/system` has a pool of its own. The locks are [`SectionLocks`], so a thread of a
//! test can wait before every section. In the replay:
//!
//! - `goOn` lets a thread go on until the system looks different, or to its end if that
//!   was the last step of the thread (`isLast`). The thread `caller` begins the end, and
//!   the thread `pool` runs what the pool has. The real threads take more sections than
//!   the model says. The tests with every place of the end cover the places between.
//! - `register` is `SharedTables::function_ref`. A call into the system first goes on
//!   with an end that has begun, as the pool does. The replay leaves that out, and the
//!   other tests have it.
//! - `failActor` sends the actor a message on which it fails, and runs its pool. When
//!   `/system` decides about the failure, it restarts the actor.
//! - `endActor` runs the pool of the actor, and `wait` both pools.
//!
//! What is compared is read from the tables of the system and from its lifecycle.

use alloc::{borrow::ToOwned, format, string::String};
use std::{
  io,
  panic::{catch_unwind, AssertUnwindSafe},
};

use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_with, HeldPool};
use super::*;
use crate::kernel::actor::FunctionRef;
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::guardian::Guardian;
use crate::kernel::tests::{
  assert_rejects_mutants_at, at_every_place, pick_bool, pick_value, run_mbt, step_by_step, SectionLocks, Steps,
  TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/guardian_stop.qnt";
const SEED: &str = "0x2656";
const SAMPLES: usize = 400;
const STEPS: usize = 10;

/// What begins the end of a system.
type Work = fn(&Executor);

/// Everything that begins the end, from a thread that runs no actor. A failure of `/`
/// or `/system` is also what a `Kill` comes to, and a stop is what a `PoisonPill` does.
const BEGINS: [(&str, Work); 7] = [
  ("somebody asks for the end", |system| system.begin_termination()),
  ("/user is stopped", |system| system.stop(&system.user_guardian().clone())),
  ("/system is stopped", |system| system.stop(&system.system_guardian.clone())),
  ("/ is stopped", |system| system.stop(&system.root_guardian.clone())),
  ("/user fails", |system| system.guardian_failed(&system.user_guardian().clone(), "Failure", None, None)),
  ("/system fails", |system| system.guardian_failed(&system.system_guardian.clone(), "Failure", None, None)),
  ("/ fails", |system| system.guardian_failed(&system.root_guardian.clone(), "Failure", None, None)),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Begin {
  Terminate,
  StopUser,
  StopSystem,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Function {
  Absent,
  Listed,
  Ended,
  Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Child {
  Running,
  Asked,
  Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Failure {
  NotYet,
  Decided,
  KeptAside,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
  takes: bool,
  function: Function,
  actor: Child,
  failure: Failure,
  told: bool,
  down: bool,
}

/// Fails on every message.
struct Fragile;

impl Actor for Fragile {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic!("the actor fails")
  }
}

/// A system with or without an actor below `/system`, and with nothing below `/user`.
struct Scene {
  system: Arc<Executor>,
  /// Runs the system, except for `actor`.
  pool: HeldPool,
  actor: Option<ActorRef>,
  /// Runs only `actor`.
  actor_pool: HeldPool,
  /// How many instances of the actor there have been.
  instances: Arc<AtomicUsize>,
  has_failed: bool,
  /// The function that somebody has registered, or `None` if it was refused.
  function: Option<Option<ActorRef>>,
}

impl Scene {
  fn new(has_actor: bool) -> Self {
    let (pool, actor_pool) = (HeldPool::default(), HeldPool::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor("actor", Arc::new(actor_pool.clone()), Throughput::new(5));
    let locks: Arc<dyn LockFactory> = Arc::new(SectionLocks::default());
    let instances = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&instances);
    let props = Props::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
      Fragile
    })
    .with_dispatcher("actor");
    let system = executor_with("Home", &Arc::new(ChannelBoundary::new()), dispatchers, locks);
    let actor = has_actor.then(|| system.try_spawn_system_actor(props, "actor").unwrap());
    let scene = Self { system, pool, actor, actor_pool, instances, has_failed: false, function: None };
    scene.run_all();
    scene
  }

  fn run_all(&self) {
    while self.pool.run_next() || self.actor_pool.run_next() {}
  }

  /// What a thread outside the system does to begin the end.
  fn begin(&self, work: Work) -> impl FnOnce() + Send + 'static {
    let system = Arc::clone(&self.system);
    move || Executor::lend(&system, work)
  }

  /// What the pool of the system does.
  fn run_pool(&self) -> impl FnOnce() + Send + 'static {
    let pool = self.pool.clone();
    move || while pool.run_next() {}
  }

  /// The run of the actor, which its dispatcher has.
  fn run_actor(&self) -> impl FnOnce() + Send + 'static {
    let pool = self.actor_pool.clone();
    move || while pool.run_next() {}
  }

  /// Lets the actor fail. It does not come to that when it has been asked to stop.
  fn fail_actor(&mut self) {
    let actor = self.actor.as_ref().expect("the scene has an actor");
    actor.tell("fail", actor.no_sender());
    self.run_actor()();
    self.has_failed = true;
  }

  /// Has `/system` restart the actor, and writes down for every decision whether
  /// `/system` was up.
  fn decisions(&self) -> Arc<Mutex<Vec<bool>>> {
    let (system, decisions) = (Arc::downgrade(&self.system), Arc::new(Mutex::new(Vec::new())));
    let log = Arc::clone(&decisions);
    let strategy = SupervisorStrategy::one_for_one(1).with_decider(move |_, _| {
      let is_up = |s: &mut ExecutorState| !s.system_guardian_failure_claimed && !s.lifecycle.is_down(Guardian::System);
      log.lock().unwrap().push(system.upgrade().unwrap().inner.with(is_up));
      Directive::Restart
    });
    self.system.register_parent_strategy(self.system.system_guardian.clone(), strategy);
    decisions
  }

  /// Registers a function with `register`, and has `watcher` watch it.
  fn register(&mut self, register: Register, watcher: &Watcher) {
    let function = taken_or_refused(&self.system, register);
    function.iter().for_each(|function| watcher.watch(function));
    self.function = Some(function);
  }

  fn look(&self) -> ModelState {
    let (takes, told) =
      self.system.inner.with(|s| (!s.lifecycle.is_down(Guardian::System), s.lifecycle.is_told(Guardian::System)));
    let is_listed = |function: &ActorRef| self.system.inner.with(|s| s.function_refs.contains(function));
    ModelState {
      takes,
      function: match &self.function {
        | None => Function::Absent,
        | Some(None) => Function::Refused,
        | Some(Some(function)) if is_listed(function) => Function::Listed,
        | Some(Some(_)) => Function::Ended,
      },
      actor: match &self.actor {
        | Some(actor) if self.system.is_live(actor) && self.actor_pool.tasks.lock().unwrap().is_empty() => {
          Child::Running
        },
        | Some(actor) if self.system.is_live(actor) => Child::Asked,
        | _ => Child::Gone,
      },
      failure: match (self.has_failed, self.instances.load(Ordering::SeqCst)) {
        | (false, _) => Failure::NotYet,
        | (true, 1) => Failure::KeptAside,
        | (true, _) => Failure::Decided,
      },
      told,
      down: self.system.is_terminated(),
    }
  }
}

type Register = fn(&Executor) -> ActorRef;

/// How somebody outside the system registers a function.
const REGISTER: Register = |system| Executor::lend(system, |system| system.function_ref("function", |_, _| {}));

/// Registers a function with `register`, and returns it unless `/system` refuses it.
fn taken_or_refused(system: &Executor, register: Register) -> Option<ActorRef> {
  let refused = "cannot create children while terminating or terminated";
  match catch_unwind(AssertUnwindSafe(|| register(system))) {
    | Ok(function) => Some(function),
    | Err(cause) => {
      assert_eq!(cause.downcast_ref::<String>().map(String::as_str), Some(refused));
      None
    },
  }
}

/// A reference of another system, which writes down whose end it is told.
struct Watcher {
  other: Executor,
  reference: FunctionRef,
  told: Arc<Mutex<Vec<ActorRef>>>,
}

impl Watcher {
  fn new() -> Self {
    let other = death_watch_executor();
    let owner = other.try_spawn_user(Props::empty(), None).unwrap();
    let told = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&told);
    let reference = other.add_function_ref(&owner, move |_, message| {
      if let Some(ended) = message.downcast_ref::<Terminated>() {
        log.lock().unwrap().push(ended.target().clone());
      }
    });
    Self { other, reference, told }
  }

  fn watch(&self, target: &ActorRef) {
    self.other.function_ref_watch(&self.reference, target);
  }

  fn told(&self) -> Vec<ActorRef> {
    self.told.lock().unwrap().clone()
  }
}

/// In Pekko the threads of the dispatchers go on with the end, whoever has stopped a
/// guardian (`ActorSystem.scala:970-979`, `:1143-1148`). Here they may run before the
/// one who begins the end has come to the end of the call.
#[test]
fn a_system_ends_without_another_call_whatever_begins_its_end() {
  for (way, begin) in BEGINS {
    for has_actor in [false, true] {
      at_every_place(|place| {
        let scene = Scene::new(has_actor);
        let is_inside = step_by_step(scene.begin(begin)).run_around(place, || scene.run_all());
        scene.run_all();
        let when = format!("{way}, an actor: {has_actor}, the pools run before section {place}");
        assert!(scene.system.is_terminated(), "the system waits for another call: {when}");
        is_inside
      });
    }
  }
}

/// `/system` takes no function once it stops, and ends each that it has taken. So no
/// function that comes late can hold the end (#2656).
#[test]
fn a_function_is_refused_or_ends_with_its_system_wherever_in_the_end_it_comes() {
  for (way, begin) in BEGINS {
    for has_actor in [false, true] {
      at_every_place(|place| {
        let (mut scene, watcher) = (Scene::new(has_actor), Watcher::new());
        let (begin, run_pool) = (scene.begin(begin), scene.run_pool());
        let end = step_by_step(move || {
          begin();
          run_pool();
        });
        let is_inside = end.run_around(place, || scene.register(REGISTER, &watcher));
        scene.run_all();
        let when = format!("{way}, an actor: {has_actor}, the function comes before section {place}");
        assert!(scene.system.is_terminated(), "the system waits: {when}");
        let taken: Vec<ActorRef> = scene.function.clone().flatten().into_iter().collect();
        assert_eq!(watcher.told(), taken, "whose end was told: {when}");
        is_inside
      });
    }
  }
}

/// The same when the end begins inside the registration, and the last actor below
/// `/system` ends after it.
#[test]
fn a_function_is_refused_or_ends_with_its_system_wherever_in_its_registration_the_end_begins() {
  for (way, begin) in BEGINS {
    at_every_place(|place| {
      let (scene, watcher) = (Scene::new(true), Watcher::new());
      let (system, answer) = (Arc::clone(&scene.system), Arc::new(Mutex::new(None)));
      let slot = Arc::clone(&answer);
      let registration = step_by_step(move || {
        let function = taken_or_refused(&system, REGISTER);
        *slot.lock().unwrap() = function;
      });
      let is_inside = registration.run_around(place, || {
        scene.begin(begin)();
        scene.run_pool()();
      });
      scene.run_all();
      let when = format!("{way} before section {place} of the registration");
      assert!(scene.system.is_terminated(), "the system waits: {when}");
      let taken: Vec<ActorRef> = answer.lock().unwrap().take().into_iter().collect();
      taken.iter().for_each(|function| watcher.watch(function));
      assert_eq!(watcher.told(), taken, "whose end was told: {when}");
      is_inside
    });
  }
}

/// The same inside the run that ends the last actor below `/system`.
#[test]
fn a_function_is_refused_wherever_in_the_run_of_the_last_actor_it_comes() {
  for (way, begin) in BEGINS {
    at_every_place(|place| {
      let (mut scene, watcher) = (Scene::new(true), Watcher::new());
      scene.begin(begin)();
      scene.run_pool()();
      let is_inside = step_by_step(scene.run_actor()).run_around(place, || scene.register(REGISTER, &watcher));
      scene.run_all();
      let when = format!("{way}, the function comes before section {place} of the run");
      assert!(scene.system.is_terminated(), "the system waits: {when}");
      assert_eq!(scene.look().function, Function::Refused, "{when}");
      is_inside
    });
  }
}

/// A guardian tells its end when nothing is left below it
/// (`dungeon/FaultHandling.scala:180-212`), wherever in its stop the last actor ends.
#[test]
fn the_system_guardian_ends_after_the_function_that_it_has_taken() {
  for (way, begin) in BEGINS {
    at_every_place(|place| {
      let scene = Scene::new(true);
      let function = scene.system.function_ref("function", |_, _| {});
      let (other, is_open) = (Watcher::new(), Arc::new(Mutex::new(Vec::new())));
      let answers = Arc::clone(&is_open);
      let owner = other.other.try_spawn_user(Props::empty(), None).unwrap();
      let of_the_guardian = other.other.add_function_ref(&owner, move |_, _| {
        answers.lock().unwrap().push(!function.is_terminated());
      });
      other.other.function_ref_watch(&of_the_guardian, &scene.system.system_guardian);
      let (begin, run_pool) = (scene.begin(begin), scene.run_pool());
      let end = step_by_step(move || {
        begin();
        run_pool();
      });
      let is_inside = end.run_around(place, scene.run_actor());
      scene.run_all();
      let when = format!("{way}, the actor ends before section {place}");
      assert!(scene.system.is_terminated(), "the system waits: {when}");
      assert_eq!(*is_open.lock().unwrap(), [false], "whether the function was open at the end of /system: {when}");
      is_inside
    });
  }
}

/// Pekko suspends `/system` as soon as it fails or stops (`dungeon/FaultHandling.scala:200-203`,
/// `:215-218`), so its strategy hears of no failure after that.
#[test]
fn the_system_guardian_decides_only_until_it_fails_or_stops() {
  for (way, begin) in BEGINS {
    at_every_place(|place| {
      let mut scene = Scene::new(true);
      let decisions = scene.decisions();
      let (begin, run_pool) = (scene.begin(begin), scene.run_pool());
      let end = step_by_step(move || {
        begin();
        run_pool();
      });
      let is_inside = end.run_around(place, || scene.fail_actor());
      scene.run_all();
      let when = format!("{way}, the actor fails before section {place}");
      let decisions = decisions.lock().unwrap();
      assert!(!decisions.contains(&false), "/system decides after its failure or its stop: {when}");
      assert!(place > 0 || *decisions == [true], "/system decides before that: {when}");
      assert!(scene.system.is_terminated(), "the system waits: {when}");
      is_inside
    });
  }
}

struct Replay {
  scene: Scene,
  begin: Begin,
  watcher: Watcher,
  threads: BTreeMap<String, Steps>,
  seen: ModelState,
}

impl Replay {
  fn new(begin: Begin, has_actor: bool) -> Self {
    let scene = Scene::new(has_actor);
    let seen = scene.look();
    Self { scene, begin, watcher: Watcher::new(), threads: BTreeMap::new(), seen }
  }

  /// Looks at the system again, and returns whether it is different now.
  fn sees_a_change(&mut self) -> bool {
    let seen = self.scene.look();
    mem::replace(&mut self.seen, seen) != self.seen
  }

  fn thread(&mut self, name: &str) -> &mut Steps {
    let (scene, begin) = (&self.scene, self.begin);
    self.threads.entry(name.to_owned()).or_insert_with(|| match (name, begin) {
      | ("pool", _) => step_by_step(scene.run_pool()),
      | (_, Begin::Terminate) => step_by_step(scene.begin(BEGINS[0].1)),
      | (_, Begin::StopUser) => step_by_step(scene.begin(BEGINS[1].1)),
      | (_, Begin::StopSystem) => step_by_step(scene.begin(BEGINS[2].1)),
    })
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
      | "init" => *self = Self::new(pick_value(step, "begin")?, pick_bool(step, "hasActor")?),
      | "goOn" => {
        let (thread, is_last) = (pick_value::<String>(step, "thread")?, pick_bool(step, "isLast")?);
        while self.thread(&thread).next() && (is_last || !self.sees_a_change()) {}
      },
      | "register" => self.scene.register(|system| system.function_ref("function", |_, _| {}), &self.watcher),
      | "failActor" => self.scene.fail_actor(),
      | "endActor" => self.scene.run_actor()(),
      | "wait" => self.scene.run_all(),
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    self.sees_a_change();
    Ok(())
  }
}

/// What a replay is before its first step.
fn nobody() -> Replay {
  Replay::new(Begin::Terminate, false)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_stop_matches_quint_spec() {
  run_mbt("guardian_stop_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_stop_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "guardian_stop_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "takes-a-function-while-it-stops",
          from: "function' = if (takes) Listed else Refused",
          to: "function' = Listed",
          differs: |model, rust| model.function == Function::Listed && rust.function == Function::Refused,
        },
        "register",
      ),
      (
        Mutant {
          name: "refuses-only-when-the-branch-has-been-stopped",
          from: "takes' = (takes and now != Mark)",
          to: "takes' = (takes and now != Look)",
          differs: |model, rust| model.takes && !rust.takes,
        },
        "goOn",
      ),
      (
        Mutant {
          name: "decides-while-it-stops",
          from: "failure' = if (takes) Decided else KeptAside",
          to: "failure' = Decided",
          differs: |model, rust| model.failure == Failure::Decided && rust.failure == Failure::KeptAside,
        },
        "failActor",
      ),
      (
        Mutant {
          name: "leaves-the-end-to-the-next-call",
          from: "task' = if (now == HandOn) true else (task and thread != \"pool\")",
          to: "task' = false",
          differs: |model, rust| !model.told && rust.told || !model.down && rust.down,
        },
        "wait",
      ),
      (
        Mutant {
          name: "ends-with-a-function-left",
          from: "val goesOn = function != Listed and places.get(\"pool\") == Over",
          to: "val goesOn = places.get(\"pool\") == Over",
          differs: |model, rust| model.told && !rust.told,
        },
        "endActor",
      ),
      (
        Mutant {
          name: "does-not-stop-its-functions",
          from: "function' = if (now == StopFunction) Ended else function",
          to: "function' = function",
          differs: |model, rust| model.function == Function::Listed && rust.function == Function::Ended,
        },
        "goOn",
      ),
      (
        Mutant {
          name: "leaves-the-end-of-the-last-actor-to-the-next-call",
          from: "val goesOn = function != Listed and places.get(\"pool\") == Over",
          to: "val goesOn = false",
          differs: |model, rust| !model.told && rust.told,
        },
        "endActor",
      ),
    ],
    nobody,
  );
}
