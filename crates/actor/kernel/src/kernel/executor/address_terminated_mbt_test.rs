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

//! Replays the traces of `address_terminated_impl` (`specs/impl/address_terminated_impl.qnt`,
//! #2503) on the executor: an actor, an actor with a remote child, or a function reference
//! watches and is watched by one remote and one local reference.
//!
//! The pool keeps the runs of the actor, and each handles one message. So a step `handle` is one
//! run, and the watches change between two runs.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
};
use core::cell::RefCell;
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::{
  address_terminated_test::ON_NODE,
  pooled_ticket_test::{executor_on, HeldPool},
  remote_watch_test::{decoded, recording_watcher, Notices, Order},
  ChildRecord, RestartHistory,
};
use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, ActorRefKind},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, FunctionRef, Props, Terminated,
  },
  dispatch::{SystemMessage, Throughput},
  executor::Executor,
  message::Message,
  sync::Arc,
  tests::{assert_rejects_mutants_at, pick_value, run_mbt, ChannelBoundary, StdLockFactory, TraceMutant},
};

const FAR: &str = "far";
const NEAR: &str = "near";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Watcher {
  Plain,
  Parent,
  Function,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Life {
  Running,
  Stopped,
}

/// The flags of a `Terminated`.
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notice {
  confirmed: bool,
  by_address: bool,
}

/// What the executor shows of the model's record. The mailbox and the queued notice show in the
/// next `handle`.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  life: Life,
  watching: BTreeSet<String>,
  watched_by: BTreeSet<String>,
  holds_child: bool,
  subscribed: bool,
  heard: usize,
  last: Notice,
  told: BTreeSet<String>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Model {
  state: Seen,
}

/// Writes down each `Terminated`, and fails on any other message.
struct Records(Notices);

impl Actor for Records {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let notice = message.downcast_ref::<Terminated>().ok_or_else(|| ActorError::message("fails"))?;
    let entry = (notice.target().clone(), notice.existence_confirmed(), notice.address_terminated());
    self.0.lock().unwrap().push(entry);
    Ok(())
  }
}

struct World {
  executor: Arc<Executor>,
  pool: HeldPool,
  watcher: ActorRef,
  /// The handle of `watcher`, if it is a function reference.
  function: Option<FunctionRef>,
  /// A local reference that answers a `Watch` without a mailbox.
  near: FunctionRef,
  /// A local reference that watches the watcher.
  near_watcher: ActorRef,
  notices: Notices,
  told: Order,
}

impl World {
  fn new(kind: Watcher) -> Self {
    let pool = HeldPool::default();
    let boundary = Arc::new(ChannelBoundary::new());
    let locks = Arc::new(StdLockFactory);
    let executor = executor_on("AddressTerminated", &boundary, Arc::new(pool.clone()), Throughput::new(1), locks);
    let notices = Notices::default();
    let inbox = notices.clone();
    let actor = executor.try_spawn_user(Props::new(move || Records(inbox.clone())), None).unwrap();
    let owner = executor.try_spawn_user(Props::empty(), None).unwrap();
    let told = Order::default();
    let near_path = "pekko://AddressTerminated/user/near#7";
    let mut world = Self {
      near_watcher: recording_watcher(&executor, near_path, ActorRefKind::Child, NEAR, &told),
      near: Self::settled(&executor, &pool).add_function_ref(&owner, |_, _| {}),
      executor,
      pool,
      watcher: actor,
      function: None,
      notices,
      told,
    };
    match kind {
      | Watcher::Plain => {},
      | Watcher::Parent => {
        let record = ChildRecord { child: decoded(ON_NODE), history: RestartHistory::new(), spawn_strategy: None };
        let hub = world.watcher.children_hub().expect("an actor has children");
        hub.insert_direct(record, &SupervisorStrategy::default_strategy());
      },
      | Watcher::Function => {
        let inbox = world.notices.clone();
        let function = world.executor.add_function_ref(&owner, move |_, message| {
          let notice = message.downcast_ref::<Terminated>().expect("only Terminated is sent");
          let entry = (notice.target().clone(), notice.existence_confirmed(), notice.address_terminated());
          inbox.lock().unwrap().push(entry);
        });
        world.watcher = function.as_actor_ref();
        world.function = Some(function);
      },
    }
    world
  }

  /// Lets every mailbox run until nothing is left.
  fn settled<'a>(executor: &'a Executor, pool: &HeldPool) -> &'a Executor {
    loop {
      executor.run_until_idle();
      if !pool.run_next() {
        return executor;
      }
    }
  }

  fn target(&self, who: &str) -> ActorRef {
    if who == FAR {
      decoded(ON_NODE)
    } else {
      self.near.as_actor_ref()
    }
  }

  /// Who watches the watcher. A remote one is decoded once more each time.
  fn subscriber(&self, who: &str) -> ActorRef {
    if who == NEAR {
      return self.near_watcher.clone();
    }
    recording_watcher(&self.executor, ON_NODE, ActorRefKind::Remote, FAR, &self.told)
  }

  /// Changes who watches the watcher at once, as its run would.
  fn change_watchers(&self, who: &str, is_added: bool) {
    let (watchee, watcher) = (self.watcher.clone(), self.subscriber(who));
    if self.function.is_some() {
      let message =
        if is_added { SystemMessage::Watch { watchee, watcher } } else { SystemMessage::Unwatch { watchee, watcher } };
      return self.executor.send_system_message(&self.watcher, message);
    }
    let mailbox = self.executor.mailbox_of(&self.watcher).expect("the actor runs");
    let changed = mailbox.with_cell_mut(|cell| {
      if is_added {
        self.executor.add_watcher(cell, &mailbox, watchee, watcher);
      } else {
        self.executor.rem_watcher(cell, watchee, watcher);
      }
    });
    changed.expect("no run holds the cell");
  }

  fn watch(&self, who: &str) {
    let target = self.target(who);
    match &self.function {
      | Some(function) => drop(self.executor.function_ref_watch(function, &target)),
      | None => self.executor.watch_directly(&self.watcher, &target).expect("no other watch message"),
    }
  }

  fn unwatch(&self, who: &str) {
    let target = self.target(who);
    match &self.function {
      | Some(function) => drop(self.executor.function_ref_unwatch(function, &target)),
      | None => self.executor.unwatch_directly(&self.watcher, &target),
    }
  }

  fn drive(&self, step: &dyn StepView) -> QuintResult {
    let who = || pick_value::<String>(step, "who");
    match step.action_taken() {
      | "watch" => self.watch(&who()?),
      | "unwatch" => self.unwatch(&who()?),
      | "addWatcher" => self.change_watchers(&who()?, true),
      | "removeWatcher" => self.change_watchers(&who()?, false),
      | "publish" => {
        let address = decoded(ON_NODE).path().root().address().clone();
        self.executor.publish_address_terminated(address);
      },
      | "farEnds" => self.watcher.send_death_watch_notification(&self.target(FAR), true, false),
      | "handle" => assert!(self.pool.run_next(), "the actor has something to handle"),
      | "restart" => {
        assert_eq!(self.pool.held(), 0, "the mailbox is empty");
        self.watcher.tell("fail", self.watcher.no_sender());
        Self::settled(&self.executor, &self.pool);
      },
      | "stop" => {
        match &self.function {
          | Some(_) => assert!(self.executor.stop_function_ref(&self.watcher)),
          | None => self.executor.stop(&self.watcher),
        }
        Self::settled(&self.executor, &self.pool);
      },
      | other => return Err(io::Error::other(format!("{other} is not a step of the replay")).into()),
    }
    Ok(())
  }

  fn watches(&self, who: &str) -> bool {
    let target = self.target(who);
    match self.watcher.function_ref_state() {
      | Some(state) => state.is_watching_own(&self.watcher, &target),
      | None => self.executor.is_watching(&self.watcher, &target),
    }
  }

  fn is_watched_by(&self, who: &str) -> bool {
    let watcher = self.subscriber(who);
    if let Some(state) = self.watcher.function_ref_state() {
      return state.is_watched_by(&watcher);
    }
    let Some(mailbox) = self.executor.mailbox_of(&self.watcher) else {
      return false;
    };
    // The table has no other reader, so the entry goes back after the look.
    let is_listed = mailbox.with_cell_mut(|cell| {
      let listed = cell.death_watch_mut().remove_watched_by(&watcher.watch_key())?;
      cell
        .death_watch_mut()
        .insert_watched_by(listed.watch_key(), listed)
        .map_or(Some(()), |_| panic!("the entry was taken out"))
    });
    is_listed.flatten().is_some()
  }

  fn is_stopped(&self) -> bool {
    match self.watcher.function_ref_state() {
      | Some(state) => !state.is_live(),
      | None => self.executor.is_actor_terminated(&self.watcher),
    }
  }

  fn observe(&self) -> Seen {
    let both = |holds: &dyn Fn(&str) -> bool| {
      [FAR, NEAR].into_iter().filter(|who| holds(who)).map(ToString::to_string).collect::<BTreeSet<_>>()
    };
    let notices = self.notices.lock().unwrap();
    assert!(notices.iter().all(|(target, ..)| *target == decoded(ON_NODE)), "only far ends");
    let last = notices.last().map(|&(_, confirmed, by_address)| Notice { confirmed, by_address });
    let holds_child = self.watcher.children_hub().is_some_and(|hub| hub.holds(&self.target(FAR)));
    Seen {
      life: if self.is_stopped() { Life::Stopped } else { Life::Running },
      watching: both(&|who| self.watches(who)),
      watched_by: both(&|who| self.is_watched_by(who)),
      holds_child: self.function.is_none() && holds_child,
      subscribed: self.executor.address_terminated_topic.is_subscribed(&self.watcher),
      heard: notices.len(),
      last: last.unwrap_or_default(),
      told: self.told.lock().unwrap().iter().map(ToString::to_string).collect(),
    }
  }
}

/// How often the replay took each action, by the kind of the watcher.
type Reached = Rc<RefCell<BTreeMap<&'static str, BTreeSet<String>>>>;

struct TopicDriver {
  world: Option<(Watcher, World)>,
  reached: Reached,
}

impl TopicDriver {
  fn new(reached: Reached) -> Self {
    Self { world: None, reached }
  }
}

impl ReplayDriver for TopicDriver {
  type State = Model;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      let kind = pick_value(step, "watcher")?;
      self.world = Some((kind, World::new(kind)));
      return Ok(());
    }
    let (kind, world) = self.world.as_ref().expect("a trace begins with init");
    let name = match kind {
      | Watcher::Plain => "plain",
      | Watcher::Parent => "parent",
      | Watcher::Function => "function",
    };
    self.reached.borrow_mut().entry(name).or_default().insert(step.action_taken().to_string());
    world.drive(step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl State<TopicDriver> for Model {
  fn from_driver(driver: &TopicDriver) -> QuintResult<Self> {
    let (_, world) = driver.world.as_ref().expect("a trace begins with init");
    Ok(Self { state: world.observe() })
  }
}

impl Driver for TopicDriver {
  type State = Model;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

const SPEC: &str = "../../crates/actor/kernel/specs/impl/address_terminated_impl.qnt";
const BOUNDS: (&str, usize, usize) = ("0x37848", 200, 15);

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn address_terminated_matches_quint_spec() {
  let reached = Reached::default();
  let (seed, traces, steps) = BOUNDS;
  let driver = TopicDriver::new(Rc::clone(&reached));
  run_mbt("address_terminated_matches_quint_spec", SPEC, None, seed, traces, steps, driver);
  let watches = ["addWatcher", "publish", "removeWatcher", "stop", "unwatch", "watch"];
  let runs = ["farEnds", "handle", "restart"];
  let of = |names: &[&str]| names.iter().map(ToString::to_string).collect::<BTreeSet<_>>();
  let all = of(&[&watches[..], &runs[..]].concat());
  let expected = BTreeMap::from([("plain", all.clone()), ("parent", all), ("function", of(&watches))]);
  assert_eq!(*reached.borrow(), expected, "every kind of watcher takes each of its steps");
}

/// Each mutant breaks one rule of the model. The replay stops at the step and the field where
/// the executor keeps it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn address_terminated_rejects_each_mutant() {
  let mutants = [
    (
      TraceMutant::<Model> {
        name: "dead-watcher-stays",
        from: "pure def addressTerminated(s: State): State = {\n    val forgot = maintained(s, { ...s, watchedBy: s.watchedBy.exclude(Set(\"far\")),",
        to: "pure def addressTerminated(s: State): State = {\n    val forgot = maintained(s, { ...s, watchedBy: s.watchedBy,",
        differs: |model, executor| {
          model.state.watched_by.contains(FAR) && !executor.state.watched_by.contains(FAR)
        },
      },
      "handle",
    ),
    (
      TraceMutant {
        name: "child-is-not-confirmed",
        from: "val confirmed = forgot.holdsChild",
        to: "val confirmed = false",
        differs: |model, executor| {
          let flags = |confirmed| Notice { confirmed, by_address: true };
          model.state.last == flags(false)
            && executor.state.last == flags(true)
            && model.state.heard == executor.state.heard
        },
      },
      "handle",
    ),
    (
      TraceMutant {
        name: "stopped-watcher-stays-subscribed",
        from: "      life: Stopped,",
        to: "      life: Stopped,\n      subscribed: s.subscribed,",
        differs: |model, executor| {
          executor.state.life == Life::Stopped && model.state.subscribed && !executor.state.subscribed
        },
      },
      "stop",
    ),
  ];
  let name = "address_terminated_rejects_each_mutant";
  assert_rejects_mutants_at(name, SPEC, None, BOUNDS, &mutants, || TopicDriver::new(Reached::default()));
}
