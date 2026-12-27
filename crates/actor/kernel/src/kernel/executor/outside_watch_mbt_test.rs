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

//! Replays the traces of `death_watch_outside_replay` (`specs/death_watch.qnt`)
//! on the executors of two actor systems (#2410).
//!
//! The outside calls `Executor::watch`, `unwatch` and `stop` while the driver
//! holds the runs that are due, so what it asks for waits in the mailboxes as
//! it does when other threads ask. `startRun` lets one mailbox run to its end.
//! The executor takes a run as a whole, so the model's states inside a run
//! are not compared.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;
use std::{io, sync::Mutex};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::{death_watch_executor, run_popped_task};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::SuppressedDeadLetter,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask, ReadyTask},
    SystemMessage,
  },
  event::{EventClass, EventStreamBus},
  executor::{ActorCell, Executor},
  message::Message,
  sync::Arc,
  tests::{assert_rejects_mutants, pick_value, run_mbt, TraceMutant},
};

const LIVE_AT_START: [&str; 4] = ["p", "c", "w", "o"];
const ACTORS: [&str; 6] = ["p", "c", "w", "x", "d", "o"];

const STOPPING: i64 = 1;
const CLOSED: i64 = 2;

/// Entries of a table, as (the actor of the table, the other actor).
type Entries = Vec<(String, String)>;

/// The variables of the model that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  turn: String,
  phase: BTreeMap<String, i64>,
  watching: BTreeSet<(String, String)>,
  watched_by: BTreeSet<(String, String)>,
  child_held: bool,
  watch_sys: BTreeSet<(String, i64, String, i64)>,
  dwn_sys: BTreeSet<(String, String, bool, i64, i64)>,
  unconfirmed: BTreeSet<i64>,
  normal: BTreeMap<String, usize>,
  delivered: Vec<(String, String, bool, i64)>,
  delivered_confirmed: Vec<bool>,
  dead_letters: Vec<i64>,
}

impl ModelState {
  fn in_phase(&self, actor: &str, phase: i64) -> bool {
    self.phase.get(actor) == Some(&phase)
  }

  /// The system messages of `actor`, in the order they were sent.
  fn system_messages(&self, actor: &str) -> Vec<String> {
    let watches = self.watch_sys.iter().filter(|message| message.0 == actor).map(|(_, kind, other, seq)| {
      let message = match kind {
        | 0 => format!("Watch({actor}, {other})"),
        | 1 => format!("Unwatch({actor}, {other})"),
        | 3 => format!("Watch({other}, {actor})"),
        | 4 => format!("Unwatch({other}, {actor})"),
        | 5 => "Terminate".to_string(),
        | other => panic!("unknown kind {other} in watchSys"),
      };
      (*seq, message)
    });
    let notices = self
      .dwn_sys
      .iter()
      .filter(|message| message.0 == actor)
      .map(|(_, ended, _, _, seq)| (*seq, format!("Ended({ended}, {})", !self.unconfirmed.contains(seq))));
    watches.chain(notices).collect::<BTreeMap<_, _>>().into_values().collect()
  }

  /// The `settled` of the replay module: no run is in the middle, and no
  /// message waits for a closed mailbox.
  fn is_between_runs(&self) -> bool {
    let answered =
      self.phase.keys().all(|actor| !self.in_phase(actor, CLOSED) || self.system_messages(actor).is_empty());
    let turn = self.turn.as_str();
    let finishes = self.in_phase(turn, STOPPING) && (turn != "p" || !self.child_held);
    let waiting = !self.in_phase(turn, STOPPING) && self.normal.get(turn).is_some_and(|count| *count > 0);
    let ran = turn.is_empty()
      || self.in_phase(turn, CLOSED)
      || !(finishes || waiting || !self.system_messages(turn).is_empty());
    answered && ran
  }
}

/// What the replay compares, in the names of the model. The entries by actor
/// are those of the actors that have not ended.
#[derive(Debug, PartialEq, Eq)]
struct Tables {
  /// Each actor, and whether it waits for its child to stop.
  stopping: BTreeMap<String, bool>,
  watching: BTreeSet<(String, String)>,
  watched_by: BTreeSet<(String, String)>,
  child_held: bool,
  system_messages: BTreeMap<String, Vec<String>>,
  normal_messages: BTreeMap<String, usize>,
  /// Watcher, ended actor, and `existenceConfirmed`.
  delivered: Vec<(String, String, bool)>,
  /// Notices to watchers that had ended.
  suppressed: usize,
}

impl Tables {
  /// The notices that were delivered, that met an ended watcher, or that wait.
  fn notices(&self) -> usize {
    let waiting = self.system_messages.values().flatten().filter(|message| message.starts_with("Ended("));
    self.delivered.len() + self.suppressed + waiting.count()
  }
}

#[derive(Debug, Deserialize)]
#[serde(from = "ModelState")]
struct Observed {
  between_runs: bool,
  tables: Tables,
}

impl PartialEq for Observed {
  /// A state inside a run equals every state: the executor is at the end of
  /// the run already.
  fn eq(&self, other: &Self) -> bool {
    !self.between_runs || !other.between_runs || self.tables == other.tables
  }
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let live = || LIVE_AT_START.into_iter().filter(|actor| !model.in_phase(actor, CLOSED));
    let confirmed = model.delivered_confirmed.iter();
    Self {
      between_runs: model.is_between_runs(),
      tables: Tables {
        stopping: live().map(|actor| (actor.to_string(), model.in_phase(actor, STOPPING))).collect(),
        watching: model.watching.clone(),
        watched_by: model.watched_by.clone(),
        child_held: model.child_held,
        system_messages: live().map(|actor| (actor.to_string(), model.system_messages(actor))).collect(),
        normal_messages: live().map(|actor| (actor.to_string(), model.normal[actor])).collect(),
        delivered: model
          .delivered
          .iter()
          .zip(confirmed)
          .map(|((watcher, ended, _, _), confirmed)| (watcher.clone(), ended.clone(), *confirmed))
          .collect(),
        suppressed: model.dead_letters.len(),
      },
    }
  }
}

/// How often the traces reached what a write of the tables from outside got
/// wrong, and the steps that only a request from outside takes.
#[derive(Debug, Default)]
struct Reached {
  /// A notice from the dead letters for an actor that had lived.
  unconfirmed_ends: usize,
  /// A mailbox with an `Unwatch` and, behind it, the `Watch` of the same watcher.
  watches_behind_unwatch: usize,
  /// A mailbox with a `Terminate` and, behind it, a `Watch`.
  watches_behind_stop: usize,
  /// An actor that watches while it waits for its child to stop.
  stopping_watchers: usize,
  /// A notice to a watcher that had ended.
  suppressed: usize,
}

impl Reached {
  fn count(&mut self, before: &Tables, after: &Tables) {
    self.unconfirmed_ends += after.delivered[before.delivered.len()..]
      .iter()
      .filter(|(_, ended, confirmed)| ended != "x" && !confirmed)
      .count();
    self.suppressed += after.suppressed - before.suppressed;
    for (actor, queue) in &after.system_messages {
      let behind = |first: &dyn Fn(&str) -> bool, then: &str| {
        queue.iter().position(|message| first(message)).is_some_and(|at| queue[at..].iter().any(|m| m == then))
      };
      for watcher in LIVE_AT_START {
        let watch = format!("Watch({actor}, {watcher})");
        let unwatch = format!("Unwatch({actor}, {watcher})");
        self.watches_behind_unwatch += usize::from(behind(&|message| message == unwatch, &watch));
        self.watches_behind_stop += usize::from(behind(&|message| message == "Terminate", &watch));
      }
    }
    self.stopping_watchers += after.watching.iter().filter(|(watcher, _)| after.stopping[watcher]).count();
  }
}

/// Records each `Terminated` it receives.
struct Watcher {
  name: &'static str,
  delivered: Arc<Mutex<Vec<(&'static str, Terminated)>>>,
}

impl Actor for Watcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.delivered.lock().unwrap().push((self.name, terminated.clone()));
    }
    Ok(())
  }
}

struct World {
  executor: Executor,
  other: Executor,
  _bus: EventStreamBus,
  refs: BTreeMap<&'static str, ActorRef>,
  delivered: Arc<Mutex<Vec<(&'static str, Terminated)>>>,
  suppressed: Arc<Mutex<usize>>,
  /// The runs that are due, in the order the mailboxes asked for them.
  due: Vec<ReadyTask<ActorCell>>,
}

impl World {
  fn new() -> Self {
    let (executor, other) = (death_watch_executor(), death_watch_executor());
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    other.set_dead_letter_bus(bus.downgrade());
    let delivered = Arc::<Mutex<Vec<(&'static str, Terminated)>>>::default();
    let watcher = |name: &'static str| {
      let delivered = Arc::clone(&delivered);
      Props::new(move || Watcher { name, delivered: Arc::clone(&delivered) })
    };
    let p = executor.try_spawn_user(watcher("p"), Some("p")).unwrap();
    let c = executor.spawn_child(&p, watcher("c"), Some("c"), SupervisorStrategy::one_for_one(2));
    let w = executor.try_spawn_user(watcher("w"), Some("w")).unwrap();
    let x = executor.try_spawn_user(watcher("x"), Some("x")).unwrap();
    let o = other.try_spawn_user(watcher("o"), Some("o")).unwrap();
    executor.run_until_idle();
    executor.stop(&x);
    executor.run_until_idle();
    other.run_until_idle();

    let suppressed = Arc::<Mutex<usize>>::default();
    let listener = executor.function_ref("suppressedNotices", {
      let suppressed = Arc::clone(&suppressed);
      move |_: Option<&ActorRef>, message: Message| {
        let letter = message.downcast_ref::<SuppressedDeadLetter>().expect("subscribed to this class");
        // A notice that finds its watcher ended is published as a `Terminated`
        // from that watcher. One that a watcher left in its mailbox is from the
        // actor it names.
        let notice = letter.message().downcast_ref::<Terminated>();
        if notice.is_some_and(|notice| letter.sender().watch_key() != notice.target().watch_key()) {
          *suppressed.lock().unwrap() += 1;
        }
      }
    });
    bus.subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());
    let refs = [("p", p), ("c", c), ("w", w), ("x", x), ("o", o)].into_iter().collect();
    Self { executor, other, _bus: bus, refs, delivered, suppressed, due: Vec::new() }
  }

  /// The executor of the actor system `name` is in.
  fn executor_of(&self, name: &str) -> &Executor {
    if name == "o" {
      &self.other
    } else {
      &self.executor
    }
  }

  /// The actor `name`. "d" is the dead letters of the system of `watcher`.
  fn target(&self, watcher: &str, name: &str) -> ActorRef {
    self.refs.get(name).cloned().unwrap_or_else(|| self.executor_of(watcher).dead_letters())
  }

  fn name_of(&self, actor: &ActorRef) -> String {
    let known = self.refs.iter().find(|(_, known)| known.watch_key() == actor.watch_key());
    known.map_or("d", |(name, _)| name).to_string()
  }

  /// Takes the due runs out of the executors, so that none starts by itself.
  fn hold_runs(&mut self) {
    for executor in [&self.executor, &self.other] {
      Executor::lend(executor, |executor| loop {
        let polled = executor.take_one_from_boundary();
        match ManualExecutor::pop(&executor.manual) {
          | Some(task) if matches!(*task.0, ManualTask::Run(_)) => self.due.push(task),
          | Some(task) => run_popped_task(executor, task),
          | None if polled => {},
          | None => break,
        }
      });
    }
  }

  /// Lets the mailbox of `name` run to its end.
  fn run(&mut self, name: &str) -> QuintResult {
    let mailbox = self.executor_of(name).mailbox_of(&self.refs[name]).ok_or_else(|| failure(name, "has ended"))?;
    let is_due = |task: &ReadyTask<ActorCell>| matches!(&*task.0, ManualTask::Run(run) if run.is_for(&mailbox));
    let mut at = self.due.iter().position(is_due);
    if at.is_none() {
      return Err(failure(name, "has messages and no due run").into());
    }
    while let Some(index) = at {
      let task = self.due.remove(index);
      Executor::lend(self.executor_of(name), |executor| run_popped_task(executor, task));
      self.hold_runs();
      at = self.due.iter().position(is_due);
    }
    Ok(())
  }

  /// What `name` watches, and who watches it.
  fn tables_of(&self, name: &str) -> (Entries, Entries) {
    let executor = self.executor_of(name);
    let watched = ACTORS.into_iter().filter(|other| executor.is_watching(&self.refs[name], &self.target(name, other)));
    let mailbox = executor.mailbox_of(&self.refs[name]).expect("an actor that has not ended has its mailbox");
    // The table has no other reader, so its entries go back after the look.
    let watchers = mailbox.with_cell_mut(|cell| {
      let watchers = cell.death_watch_mut().take_watchers();
      for watcher in &watchers {
        cell.death_watch_mut().insert_watched_by(watcher.watch_key(), watcher.clone());
      }
      watchers
    });
    let watchers = watchers.expect("no run holds the cell");
    (
      watched.map(|other| (name.to_string(), other.to_string())).collect(),
      watchers.iter().map(|watcher| (name.to_string(), self.name_of(watcher))).collect(),
    )
  }

  fn describe(&self, message: &SystemMessage) -> String {
    match message {
      | SystemMessage::Watch { watchee, watcher } => {
        format!("Watch({}, {})", self.name_of(watchee), self.name_of(watcher))
      },
      | SystemMessage::Unwatch { watchee, watcher } => {
        format!("Unwatch({}, {})", self.name_of(watchee), self.name_of(watcher))
      },
      | SystemMessage::Terminate => "Terminate".to_string(),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, .. } => {
        format!("Ended({}, {existence_confirmed})", self.name_of(actor))
      },
      | other => format!("{other:?}"),
    }
  }

  fn tables(&self) -> Tables {
    let live = || {
      LIVE_AT_START.into_iter().filter_map(|name| {
        let executor = self.executor_of(name);
        let ended = executor.is_actor_terminated(&self.refs[name]);
        (!ended).then(|| (name, executor.mailbox_of(&self.refs[name]).expect("a live actor has its mailbox")))
      })
    };
    let (watching, watched_by): (Vec<_>, Vec<_>) = live().map(|(name, _)| self.tables_of(name)).unzip();
    Tables {
      stopping: live()
        .map(|(name, _)| (name.to_string(), self.executor_of(name).is_terminating(&self.refs[name])))
        .collect(),
      watching: watching.into_iter().flatten().collect(),
      watched_by: watched_by.into_iter().flatten().collect(),
      child_held: self.executor.child_of(&self.refs["p"], "c").is_some(),
      system_messages: live()
        .map(|(name, mailbox)| {
          (name.to_string(), mailbox.queued_system_messages().iter().map(|message| self.describe(message)).collect())
        })
        .collect(),
      normal_messages: live().map(|(name, mailbox)| (name.to_string(), mailbox.number_of_messages())).collect(),
      delivered: self
        .delivered
        .lock()
        .unwrap()
        .iter()
        .map(|(watcher, ended)| (watcher.to_string(), self.name_of(ended.target()), ended.existence_confirmed()))
        .collect(),
      suppressed: *self.suppressed.lock().unwrap(),
    }
  }
}

fn failure(name: &str, what: &str) -> io::Error {
  io::Error::other(format!("{name} {what}"))
}

struct OutsideDriver {
  world: World,
  reached: Rc<RefCell<Reached>>,
}

impl OutsideDriver {
  fn new(reached: Rc<RefCell<Reached>>) -> Self {
    Self { world: World::new(), reached }
  }

  /// Takes `action` and returns whether it changed the actors.
  fn drive(&mut self, step: &dyn StepView) -> QuintResult<bool> {
    let world = &mut self.world;
    let name = |pick: &str| pick_value::<String>(step, pick);
    match step.action_taken() {
      | "askWatch" => {
        let (s, t) = (name("s")?, name("t")?);
        world.executor_of(&s).watch(&world.refs[s.as_str()], &world.target(&s, &t));
      },
      | "askUnwatch" => {
        let (s, t) = (name("s")?, name("t")?);
        world.executor_of(&s).unwatch(&world.refs[s.as_str()], &world.target(&s, &t));
      },
      | "askStop" => {
        let t = name("t")?;
        world.executor_of(&t).stop(&world.refs[t.as_str()]);
      },
      | "watchInside" => {
        let (s, t) = (name("s")?, name("t")?);
        world.executor_of(&s).in_context_of(&world.refs[s.as_str()], |context| {
          context.watch(&world.target(&s, &t)).expect("a first watch is accepted");
        });
      },
      | "unwatchInside" => {
        let (s, t) = (name("s")?, name("t")?);
        world.executor_of(&s).in_context_of(&world.refs[s.as_str()], |context| {
          context.unwatch(&world.target(&s, &t));
        });
      },
      | "startRun" => {
        world.run(&name("a")?)?;
        return Ok(true);
      },
      // The executor took these with the run or the message before them.
      | "continueRun" | "answerClosedRequest" | "suppressClosedNotice" => return Ok(false),
      | other => return Err(failure(other, "is not a step of the replay").into()),
    }
    world.hold_runs();
    Ok(true)
  }
}

impl State<OutsideDriver> for Observed {
  fn from_driver(driver: &OutsideDriver) -> QuintResult<Self> {
    Ok(Self { between_runs: true, tables: driver.world.tables() })
  }
}

impl ReplayDriver for OutsideDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.world = World::new();
      return Ok(());
    }
    let before = self.world.tables();
    if self.drive(step)? {
      self.reached.borrow_mut().count(&before, &self.world.tables());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for OutsideDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

const SPEC: &str = "../../crates/actor/kernel/specs/impl/death_watch_impl.qnt";
const MAIN: Option<&str> = Some("death_watch_outside_replay");
const SEED: &str = "0x2410";
const TRACES: usize = 200;
const STEPS: usize = 60;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_from_outside_mbt() {
  let reached = Rc::<RefCell<Reached>>::default();
  run_mbt("watch_from_outside_mbt", SPEC, MAIN, SEED, TRACES, STEPS, OutsideDriver::new(Rc::clone(&reached)));
  let reached = reached.borrow();
  let counts = [
    reached.unconfirmed_ends,
    reached.watches_behind_unwatch,
    reached.watches_behind_stop,
    reached.stopping_watchers,
    reached.suppressed,
  ];
  assert!(counts.iter().all(|count| *count > 0), "the traces reach every case of a watch from outside: {reached:?}");
}

// Negative controls: each mutant breaks one rule of the model, and the executors
// reject its traces on what that rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_from_outside_rejects_each_mutant() {
  let mutants = [
    // Before #2410 the outside wrote both tables at once.
    TraceMutant::<Observed> {
      name: "watch-writes-both-tables",
      from: "action askWatch(s: str, t: str): bool = sendTo(s, KindAskedWatch, t)",
      to: "action askWatch(s: str, t: str): bool = askWatchWritesTablesFault(s, t)",
      differs: |model, rust| model.tables.system_messages != rust.tables.system_messages,
    },
    // The outside takes the entry out of the watcher's table and sends the
    // Unwatch itself.
    TraceMutant {
      name: "unwatch-writes-watcher-table",
      from: "action askUnwatch(s: str, t: str): bool = sendTo(s, KindAskedUnwatch, t)",
      to: "action askUnwatch(s: str, t: str): bool = unwatch(s, t, 1)",
      differs: |model, rust| model.tables.system_messages != rust.tables.system_messages,
    },
    // The dead letters confirm that the actor existed.
    TraceMutant {
      name: "dead-letters-confirm-existence",
      from: "action routeClosed(t: str): bool = routeClosedWith(t, false, true, true)",
      to: "action routeClosed(t: str): bool = routeClosedWith(t, false, false, true)",
      differs: |model, rust| {
        let confirmed = |tables: &Tables| tables.delivered.iter().filter(|(_, _, confirmed)| *confirmed).count();
        confirmed(&model.tables) > confirmed(&rust.tables)
          || model.tables.system_messages != rust.tables.system_messages
      },
    },
    // Nobody answers the Watch that waited behind the Terminate: the notice is
    // missing, or a stopping watcher still waits for it.
    TraceMutant {
      name: "no-answer-behind-a-stop",
      from: "val answers = shouldAnswer or",
      to: "val answers = (shouldAnswer and watchee == \"x\") or",
      differs: |model, rust| {
        model.tables.notices() < rust.tables.notices() || model.tables.watching.len() > rust.tables.watching.len()
      },
    },
    // An actor that was asked to watch while it stopped leaves its entry behind.
    TraceMutant {
      name: "stop-keeps-a-late-watch",
      from: "action finishStop(t: str): bool = finishStopWith(t, true)",
      to: "action finishStop(t: str): bool = finishStopWith(t, false)",
      differs: |model, rust| model.tables.watching.len() > rust.tables.watching.len(),
    },
  ];
  assert_rejects_mutants("watch_from_outside_rejects_each_mutant", SPEC, MAIN, (SEED, TRACES, STEPS), &mutants, || {
    OutsideDriver::new(Rc::default())
  });
}
