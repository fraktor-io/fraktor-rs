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

//! How the parent of `/` decides whether the termination of a system completes
//! (#2688), and the replay of `specs/impl/bubble_walker_impl.qnt` on a real [`Executor`].
//!
//! The system runs on a pool whose tickets the test hands out, and the actor below
//! `/system` has a pool of its own. In the replay the pool of the system runs after
//! every action, so the end comes as far as it can. The pool of the actor runs when the
//! model lets the actor end, and after a close by force.
//!
//! `/` fails and stops through the executor, as a `Kill` and a `PoisonPill` for it do,
//! and it is the executor that tells the walker. The other messages for the walker go to
//! the reference that `/` has for its parent.

use alloc::{boxed::Box, format};
use core::any::Any;
use std::io;

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::non_user_guardian_failure_test::error_stream;
use super::pooled_ticket_test::{executor_under, Handling, HeldPool};
use super::{
  ActorRef, Arc, AtomicUsize, ChannelBoundary, EventSink, Executor, Failure, FailureKind, Kill, LockFactory, Mutex,
  Ordering, Props, RestartCause, SystemMessage,
};
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::execution_host::DropBoth;
use crate::kernel::tests::{
  assert_rejects_mutants, assert_rejects_mutants_at, at_every_place, pick_bool, pick_value, run_mbt, step_by_step,
  SectionLocks, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/bubble_walker_impl.qnt";
const SEED: &str = "0x2688";
const SAMPLES: usize = 400;
const STEPS: usize = 10;

/// The system messages that `/` never sends its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Create,
  Suspend,
  Resume,
  Recreate,
  Terminate,
  Supervise,
  Watch,
  Unwatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Walker {
  Walking,
  RootEnded,
  RootFailed,
}

/// What has become of the termination callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Callback {
  Kept,
  Ran,
  Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  walker: Walker,
  is_busy: bool,
  is_closed: bool,
  is_complete: bool,
  callback: Callback,
  failures: i64,
  unexpected: i64,
}

/// What the termination callback holds. It writes down whether the callback runs or is
/// dropped without running.
struct Capture(Arc<Mutex<Callback>>);

impl Capture {
  fn run(self) {
    *self.0.lock().unwrap() = Callback::Ran;
  }
}

impl Drop for Capture {
  fn drop(&mut self) {
    let mut callback = self.0.lock().unwrap();
    if *callback == Callback::Kept {
      *callback = Callback::Dropped;
    }
  }
}

/// Counts what the walker logs: the failures of `/`, and the messages that it does not
/// expect.
#[derive(Default)]
struct WalkerLog {
  failures: AtomicUsize,
  unexpected: AtomicUsize,
}

impl EventSink for WalkerLog {
  fn publish(&self, event: &dyn LogEvent) {
    if event.log_source() != "LocalActorRefProvider" {
      return;
    }
    let text = event.message().unwrap_or_default();
    if text.contains("failed, shutting down!") {
      self.failures.fetch_add(1, Ordering::SeqCst);
    } else if text.contains("received unexpected") {
      self.unexpected.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A system with a termination callback, and with at most one actor, below `/system`.
struct Scene {
  system: Arc<Executor>,
  /// Runs the system, except for `actor`.
  pool: HeldPool,
  /// Runs the tasks of the default dispatcher, and may refuse them.
  default_pool: HeldPool,
  actor: Option<ActorRef>,
  /// Runs only `actor`.
  actor_pool: HeldPool,
  log: Arc<WalkerLog>,
  callback: Arc<Mutex<Callback>>,
}

impl Scene {
  fn new(has_actor: bool) -> Self {
    let (pool, default_pool, actor_pool) = (HeldPool::default(), HeldPool::default(), HeldPool::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(default_pool.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor("actor", Arc::new(actor_pool.clone()), Throughput::new(5));
    let locks: Arc<dyn LockFactory> = Arc::new(SectionLocks::default());
    let system = executor_under(None, "Home", &Arc::new(ChannelBoundary::new()), dispatchers, locks);
    let log = Arc::new(WalkerLog::default());
    // The log of the provider asks the level of the event stream (`ActorRefProvider.scala:411-412`), which is
    // off until somebody sets it (`event/Logging.scala:53`).
    system.set_event_stream(error_stream(&system, &system));
    system.set_event_sink(log.clone());
    let actor = has_actor.then(|| {
      system.try_spawn_system_actor(Props::empty().with_dispatcher("actor"), "actor").expect("the actor starts")
    });
    let callback = Arc::new(Mutex::new(Callback::Kept));
    let capture = Capture(Arc::clone(&callback));
    assert!(system.register_system_termination(move || capture.run()).is_ok(), "the system takes a callback");
    let scene = Self { system, pool, default_pool, actor, actor_pool, log, callback };
    scene.run_all();
    scene
  }

  fn run_all(&self) {
    while self.pool.run_next() || self.default_pool.run_next() || self.actor_pool.run_next() {}
  }

  /// What the pool of the system does.
  fn run_pool(&self) -> impl FnOnce() + Send + 'static {
    let (pool, default_pool) = (self.pool.clone(), self.default_pool.clone());
    move || while pool.run_next() || default_pool.run_next() {}
  }

  /// The default dispatcher refuses what comes to it: a task and its second try.
  fn refuse_tasks(&self) {
    self.default_pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);
  }

  /// `/` fails, as a `Kill` makes it.
  fn fail_root(&self) -> impl FnOnce() + Send + 'static {
    let system = Arc::clone(&self.system);
    move || {
      system.root_guardian.tell(Kill, system.dead_letters.as_ref().clone());
    }
  }

  /// The last handle of the system is dropped.
  fn abandon(&self) -> impl FnOnce() + Send + 'static {
    let system = Arc::clone(&self.system);
    move || {
      Executor::lend(&system, |system| system.begin_termination());
      system.abandon();
      Executor::lend(&system, |_| ());
    }
  }

  /// The actor is asked to stop, unless somebody has done so already, and its dispatcher
  /// runs it.
  fn end_actor(&self) -> impl FnOnce() + Send + 'static {
    let (system, actor, pool) = (Arc::clone(&self.system), self.actor.clone(), self.actor_pool.clone());
    move || {
      let actor = actor.expect("the scene has an actor");
      Executor::lend(&system, |system| system.stop(&actor));
      while pool.run_next() {}
    }
  }

  /// A forced release closes the system from outside.
  fn close_by_force(&self) {
    self.system.force_release();
    self.run_all();
  }

  fn send_to_the_walker(&self, kind: Kind) {
    let (root, walker) = (self.system.root_guardian.clone(), self.system.root_guardian_parent.clone());
    let message = match kind {
      | Kind::Create => SystemMessage::Create { failure: None },
      | Kind::Suspend => SystemMessage::Suspend,
      | Kind::Resume => SystemMessage::Resume { cause: None },
      | Kind::Recreate => SystemMessage::Recreate { cause: failure_of(&root) },
      | Kind::Terminate => SystemMessage::Terminate,
      | Kind::Supervise => SystemMessage::Supervise { child: root, is_async: true },
      | Kind::Watch => SystemMessage::Watch { watchee: walker, watcher: root },
      | Kind::Unwatch => SystemMessage::Unwatch { watchee: walker, watcher: root },
    };
    self.system.send_system_message(&self.system.root_guardian_parent, message);
  }

  fn look(&self) -> ModelState {
    let walker = &self.system.bubble_walker;
    let count = |events: &AtomicUsize| i64::try_from(events.load(Ordering::SeqCst)).expect("a small count");
    ModelState {
      walker: match (walker.has_ended(), walker.has_failed()) {
        | (true, _) => Walker::RootEnded,
        | (_, true) => Walker::RootFailed,
        | _ => Walker::Walking,
      },
      is_busy: self.actor.as_ref().is_some_and(|actor| self.system.is_live(actor)),
      is_closed: self.system.is_terminated(),
      is_complete: self.system.termination_future().is_completed(),
      callback: *self.callback.lock().unwrap(),
      failures: count(&self.log.failures),
      unexpected: count(&self.log.unexpected),
    }
  }
}

/// The cause of a restart that answers a failure of `child`.
fn failure_of(child: &ActorRef) -> RestartCause {
  RestartCause::of(&Failure {
    child: child.clone(),
    original_actor: None,
    kind: FailureKind::MessageHandling,
    cause_name: "Failure",
    message: None,
    cause_type: "Failure",
    causes: DropBoth::new(None, None),
    initialization_path: None,
    escalation: false,
  })
}

/// Something that has to happen before a system closes whose `/` has failed.
type Event = fn(&Scene) -> Box<dyn FnOnce() + Send>;

const EVENTS: [(&str, Event); 3] = [
  ("/ fails", |scene| Box::new(scene.fail_root())),
  ("the last handle is dropped", |scene| Box::new(scene.abandon())),
  ("the last actor ends", |scene| Box::new(scene.end_actor())),
];

/// A system whose `/` has failed closes once nobody has it any more and nothing is left
/// below `/`, whichever of these comes last, and wherever inside another one. If `/` ends
/// before it could fail, the termination completes. Either way the system frees its pools.
#[test]
fn a_dropped_system_closes_wherever_its_root_guardian_fails() {
  for before in 0..EVENTS.len() {
    for around in (0..EVENTS.len()).filter(|&around| around != before) {
      let [(first, begin), (second, go_on), (last, come_in)] = [before, around, 3 - before - around].map(|n| EVENTS[n]);
      at_every_place(|place| {
        let scene = Scene::new(true);
        begin(&scene)();
        scene.run_pool()();
        let (go_on, run_pool) = (go_on(&scene), scene.run_pool());
        let work = step_by_step(move || {
          go_on();
          run_pool();
        });
        let is_inside = work.run_around(place, || {
          come_in(&scene)();
          scene.run_pool()();
        });
        scene.run_all();
        let when = format!("{first}, then {second}, and at place {place} of that {last}");
        let seen = scene.look();
        assert!(seen.is_closed, "the system stays open: {when}");
        let (completes, callback) = match seen.walker {
          | Walker::RootEnded => (true, Callback::Ran),
          | _ => (false, Callback::Dropped),
        };
        assert_eq!((seen.is_complete, seen.callback), (completes, callback), "{:?}: {when}", seen.walker);
        assert_eq!(scene.actor_pool.shutdowns.load(Ordering::SeqCst), 1, "the pool of the actor goes on: {when}");
        is_inside
      });
    }
  }
}

/// A caller driving the end still owns the forced close after the default dispatcher
/// rejects the callbacks (`Dispatcher.scala:103-118`, `ActorSystem.scala:1335-1342`).
#[test]
fn refusing_the_callbacks_leaves_the_close_to_the_caller() {
  let scene = Scene::new(true);
  scene.abandon()();
  scene.run_pool()();
  scene.refuse_tasks();
  scene.end_actor()();
  scene.run_all();

  let refused = scene.look();
  assert_eq!(refused.walker, Walker::RootEnded);
  assert_eq!(refused.callback, Callback::Dropped);
  assert!(!refused.is_complete);
  assert!(!refused.is_closed);

  scene.close_by_force();
  assert_eq!(scene.look(), ModelState { is_closed: true, ..refused });
}

struct Replay {
  scene: Scene,
}

impl Replay {
  fn new(has_actor: bool) -> Self {
    Self { scene: Scene::new(has_actor) }
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    Ok(replay.scene.look())
  }
}

impl ReplayDriver for Replay {
  type State = ModelState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let scene = &self.scene;
    match step.action_taken() {
      | "init" => *self = Self::new(pick_bool(step, "hasActor")?),
      | "failRoot" => scene.fail_root()(),
      | "stopRoot" => Executor::lend(&scene.system, |system| system.stop(&system.root_guardian)),
      | "askForTheEnd" => Executor::lend(&scene.system, |system| system.begin_termination()),
      | "endActor" => scene.end_actor()(),
      | "refuseTasks" => scene.refuse_tasks(),
      | "abandon" => scene.abandon()(),
      | "closeByForce" => scene.close_by_force(),
      | "sendSystemMessage" => scene.send_to_the_walker(pick_value(step, "kind")?),
      | "tellMessage" => {
        let walker = &scene.system.root_guardian_parent;
        walker.tell("message", walker.no_sender());
      },
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    self.scene.run_pool()();
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// What a replay is before its first step.
fn nobody() -> Replay {
  Replay::new(false)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bubble_walker_matches_quint_spec() {
  run_mbt("bubble_walker_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bubble_walker_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "bubble_walker_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "failure-does-not-decide",
          from: "| Failed => { walker: RootFailed, does: StopRoot }",
          to: "| Failed => { walker: walker, does: StopRoot }",
          differs: |model, rust| model.walker != Walker::RootFailed && rust.walker == Walker::RootFailed,
        },
        "failRoot",
      ),
      (
        Mutant {
          name: "failure-closes-the-system",
          from: "else settle(failed)",
          to: "else close(failed, true)",
          differs: |model, rust| model.is_closed && !rust.is_closed,
        },
        "failRoot",
      ),
      (
        Mutant {
          name: "stopped-root-still-fails",
          from: "if (now.rootStops or answer.does != StopRoot) now",
          to: "if (answer.does != StopRoot) now",
          differs: |model, rust| model.walker == Walker::RootFailed && rust.walker == Walker::Walking,
        },
        "failRoot",
      ),
      (
        Mutant {
          name: "last-actor-closes-a-failed-system",
          from: "settle({ ...now, isBusy: false })",
          to: "{ ...settle({ ...now, isBusy: false, isAbandoned: true }), isAbandoned: now.isAbandoned }",
          differs: |model, rust| model.is_closed && !rust.is_closed,
        },
        "endActor",
      ),
      (
        Mutant {
          name: "only-the-drop-closes-a-failed-system",
          from: "settle({ ...now, isBusy: false })",
          to: "{ ...settle({ ...now, isBusy: false, isAbandoned: false }), isAbandoned: now.isAbandoned }",
          differs: |model, rust| !model.is_closed && rust.is_closed,
        },
        "endActor",
      ),
      (
        Mutant {
          name: "supervise-is-logged",
          from: "| Supervise => { walker: walker, does: Ignore }",
          to: "| Supervise => { walker: walker, does: ReportUnexpected }",
          differs: |model, rust| model.unexpected > rust.unexpected,
        },
        "sendSystemMessage",
      ),
      (
        Mutant {
          name: "late-message-is-logged",
          from: "(if (now.walker == Walking) 1 else 0)",
          to: "1",
          differs: |model, rust| model.unexpected > rust.unexpected,
        },
        "tellMessage",
      ),
      (
        Mutant {
          name: "forced-close-runs-the-callbacks",
          from: "DeathWatchNotification).walker }, false)",
          to: "DeathWatchNotification).walker }, true)",
          differs: |model, rust| model.callback == Callback::Ran && rust.callback == Callback::Dropped,
        },
        "closeByForce",
      ),
      (
        Mutant {
          name: "forced-close-leaves-the-walker",
          from: "walker: receive(now.walker, DeathWatchNotification).walker }",
          to: "walker: now.walker }",
          differs: |model, rust| model.walker == Walker::Walking && rust.walker == Walker::RootEnded,
        },
        "closeByForce",
      ),
      (
        Mutant {
          name: "forced-close-completes-after-a-refusal",
          from: "isComplete: s.walker == RootEnded and not(s.isRefused),",
          to: "isComplete: s.walker == RootEnded,",
          differs: |model, rust| model.is_complete && !rust.is_complete && rust.is_closed,
        },
        "closeByForce",
      ),
      (
        Mutant {
          name: "refused-callbacks-run",
          from: "if (answer.does == CompleteTermination and s.refuses)",
          to: "if (false)",
          differs: |model, rust| model.callback == Callback::Ran && rust.callback == Callback::Dropped,
        },
        "endActor",
      ),
    ],
    nobody,
  );
}

/// Two rules more. Each of them counts as soon as `/` has failed and nothing is left below
/// it, whichever of the two comes last.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bubble_walker_rejects_a_failure_that_counts_no_more() {
  assert_rejects_mutants(
    "bubble_walker_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "end-after-a-failure-completes",
        from: "receive(s.walker, DeathWatchNotification)",
        to: "receive(Walking, DeathWatchNotification)",
        differs: |model, rust| model.walker == Walker::RootEnded && rust.walker == Walker::RootFailed,
      },
      Mutant {
        name: "drop-runs-the-callbacks",
        from: "close(ended, false)",
        to: "close(ended, true)",
        differs: |model, rust| model.callback == Callback::Ran && rust.callback == Callback::Dropped,
      },
    ],
    nobody,
  );
}
