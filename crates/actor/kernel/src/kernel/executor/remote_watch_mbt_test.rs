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

//! Replays the traces of `death_watch_remote_replay` (`specs/impl/death_watch_impl.qnt`)
//! on the executor (#2503): which entry of the watch tables a newly decoded reference to
//! a remote actor finds, and that a stopping actor tells its remote watchers first.
//!
//! The driver decodes each remote reference anew, so none shares an endpoint with an
//! earlier one, and lets every mailbox run to its end after each step.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::{
  death_watch_executor,
  remote_watch_test::{decoded, recording_watcher, spawn_recorder, watch_from_outside, Notices, Order},
};
use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, ActorRefKind},
    Props,
  },
  dispatch::SystemMessage,
  executor::Executor,
  tests::{assert_rejects_mutants, pick_value, run_mbt, TraceMutant},
};

/// The name and the uid of an actor of `death_watch_remote_replay`.
type RemoteId = (String, i64);

/// Its actors, whose paths end in these.
const REMOTE_ACTORS: [&str; 3] = ["worker#1", "worker#2", "other#1"];
const LOCAL_ACTORS: [&str; 2] = ["one#1", "two#2"];

fn id_of(label: &str) -> RemoteId {
  let (name, uid) = label.split_once('#').expect("a label has a uid");
  (name.to_string(), uid.parse().expect("the uid is a number"))
}

fn id_of_ref(actor: &ActorRef) -> RemoteId {
  (actor.path().name().to_string(), i64::from(actor.uid()))
}

fn label_of(id: &RemoteId) -> &'static str {
  REMOTE_ACTORS.into_iter().chain(LOCAL_ACTORS).find(|label| id_of(label) == *id).expect("an actor of the model")
}

fn remote_path(id: &RemoteId) -> String {
  format!("pekko://peer@10.0.0.2:2552/user/{}", label_of(id))
}

/// A reference of the model, without the endpoint: the executor has its own.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteModelRef {
  id: RemoteId,
  is_local: bool,
}

/// Watchers that were told one after the other and are all local or all remote.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToldGroup {
  is_local: bool,
  ids: BTreeSet<RemoteId>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteModelState {
  watching: Vec<RemoteModelRef>,
  watched_by: Vec<RemoteModelRef>,
  stopped: bool,
  delivered: Vec<RemoteId>,
  told: Vec<ToldGroup>,
}

/// What the replay compares. An actor that has two entries stands twice in a table.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "RemoteModelState")]
struct RemoteTables {
  watching: Vec<RemoteId>,
  watched_by: Vec<RemoteId>,
  stopped: bool,
  delivered: Vec<RemoteId>,
  told: Vec<ToldGroup>,
}

fn sorted(ids: impl Iterator<Item = RemoteId>) -> Vec<RemoteId> {
  let mut ids: Vec<_> = ids.collect();
  ids.sort_unstable();
  ids
}

impl From<RemoteModelState> for RemoteTables {
  fn from(model: RemoteModelState) -> Self {
    Self {
      watching: sorted(model.watching.into_iter().map(|entry| entry.id)),
      watched_by: sorted(model.watched_by.into_iter().map(|entry| entry.id)),
      stopped: model.stopped,
      delivered: model.delivered,
      told: model.told,
    }
  }
}

/// How often a newly decoded reference met the entry of an earlier one, by action,
/// and how often an actor stopped with remote and local watchers.
#[derive(Debug, Default)]
struct RemoteReached(BTreeMap<String, usize>);

struct RemoteWorld {
  executor: Executor,
  watcher: ActorRef,
  notices: Notices,
  watchee: ActorRef,
  locals: Vec<ActorRef>,
  order: Order,
}

impl RemoteWorld {
  fn new() -> Self {
    let executor = death_watch_executor();
    let (watcher, notices) = spawn_recorder(&executor);
    let watchee = executor.try_spawn_user(Props::empty(), None).unwrap();
    let order = Order::default();
    let local = |label| {
      let path = format!("pekko://DeathWatch/user/{label}");
      recording_watcher(&executor, &path, ActorRefKind::Child, label, &order)
    };
    let locals = LOCAL_ACTORS.map(local).into();
    executor.run_until_idle();
    Self { executor, watcher, notices, watchee, locals, order }
  }

  /// The watcher `picked`: a local one as it is, a remote one decoded once more.
  fn watcher_ref(&self, picked: &RemoteModelRef) -> ActorRef {
    if picked.is_local {
      return self.locals.iter().find(|local| id_of_ref(local) == picked.id).expect("a local watcher").clone();
    }
    let label = label_of(&picked.id);
    recording_watcher(&self.executor, &remote_path(&picked.id), ActorRefKind::Remote, label, &self.order)
  }

  fn drive(&self, step: &dyn StepView) -> QuintResult {
    let Self { executor, watcher, watchee, .. } = self;
    let target = || pick_value::<RemoteId>(step, "id").map(|id| decoded(&remote_path(&id)));
    let subscriber = || pick_value::<RemoteModelRef>(step, "watcher").map(|picked| self.watcher_ref(&picked));
    match step.action_taken() {
      | "watch" => executor.watch(watcher, &target()?),
      | "unwatch" => executor.unwatch(watcher, &target()?),
      | "remoteEnds" => watcher.send_death_watch_notification(&target()?, true, false),
      | "addWatcher" => watch_from_outside(executor, watchee, &subscriber()?),
      | "removeWatcher" => {
        let unwatch = SystemMessage::Unwatch { watchee: watchee.clone(), watcher: subscriber()? };
        executor.send_system_message(watchee, unwatch);
      },
      | "stop" => executor.stop(watchee),
      | other => return Err(io::Error::other(format!("{other} is not a step of the replay")).into()),
    }
    executor.run_until_idle();
    Ok(())
  }

  /// The entries of both tables. They have no other reader, so they go back after the look.
  fn entries(&self) -> (Vec<RemoteId>, Vec<RemoteId>) {
    let mailbox = self.executor.mailbox_of(&self.watcher).expect("the watcher runs");
    let watching = mailbox.with_cell_mut(|cell| {
      let watched = cell.watching().take_all();
      for (actor, message) in &watched {
        cell.watching().register(&*self.executor.locks, actor, message.clone());
      }
      watched
    });
    let watched_by = self.executor.mailbox_of(&self.watchee).and_then(|mailbox| {
      mailbox.with_cell_mut(|cell| {
        let watchers = cell.death_watch_mut().take_watchers();
        for watcher in &watchers {
          cell.death_watch_mut().insert_watched_by(watcher.watch_key(), watcher.clone());
        }
        watchers
      })
    });
    (
      sorted(watching.expect("no run holds the cell").iter().map(|(actor, _)| id_of_ref(actor))),
      sorted(watched_by.unwrap_or_default().iter().map(id_of_ref)),
    )
  }

  fn tables(&self) -> RemoteTables {
    let (watching, watched_by) = self.entries();
    let mut told: Vec<ToldGroup> = Vec::new();
    for label in self.order.lock().unwrap().iter() {
      let is_local = LOCAL_ACTORS.contains(label);
      match told.last_mut() {
        | Some(group) if group.is_local == is_local => {
          assert!(group.ids.insert(id_of(label)), "{label} is told once");
        },
        | _ => told.push(ToldGroup { is_local, ids: BTreeSet::from([id_of(label)]) }),
      }
    }
    RemoteTables {
      watching,
      watched_by,
      stopped: self.executor.is_actor_terminated(&self.watchee),
      delivered: self.notices.lock().unwrap().iter().map(|(target, _, _)| id_of_ref(target)).collect(),
      told,
    }
  }
}

struct RemoteDriver {
  world: RemoteWorld,
  reached: Rc<RefCell<RemoteReached>>,
}

impl RemoteDriver {
  fn new(reached: Rc<RefCell<RemoteReached>>) -> Self {
    Self { world: RemoteWorld::new(), reached }
  }

  /// Whether `step` meets an entry that another reference made, or stops the actor.
  fn is_telling(step: &dyn StepView, before: &RemoteTables) -> QuintResult<bool> {
    Ok(match step.action_taken() {
      | "watch" | "unwatch" | "remoteEnds" => before.watching.contains(&pick_value(step, "id")?),
      | "addWatcher" | "removeWatcher" => {
        let picked = pick_value::<RemoteModelRef>(step, "watcher")?;
        !picked.is_local && before.watched_by.contains(&picked.id)
      },
      | _ => true,
    })
  }
}

impl State<RemoteDriver> for RemoteTables {
  fn from_driver(driver: &RemoteDriver) -> QuintResult<Self> {
    Ok(driver.world.tables())
  }
}

impl ReplayDriver for RemoteDriver {
  type State = RemoteTables;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.world = RemoteWorld::new();
      return Ok(());
    }
    if Self::is_telling(step, &self.world.tables())? {
      *self.reached.borrow_mut().0.entry(step.action_taken().to_string()).or_default() += 1;
    }
    self.world.drive(step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RemoteDriver {
  type State = RemoteTables;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

const SPEC: &str = "../../crates/actor/kernel/specs/impl/death_watch_impl.qnt";
const MAIN: Option<&str> = Some("death_watch_remote_replay");
const BOUNDS: (&str, usize, usize) = ("0x2503", 100, 25);

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watch_mbt() {
  let reached = Rc::<RefCell<RemoteReached>>::default();
  let (seed, traces, steps) = BOUNDS;
  let driver = RemoteDriver::new(Rc::clone(&reached));
  run_mbt("remote_watch_mbt", SPEC, MAIN, seed, traces, steps, driver);
  let reached = reached.borrow();
  let actions: Vec<_> = reached.0.keys().map(String::as_str).collect();
  assert_eq!(actions, ["addWatcher", "remoteEnds", "removeWatcher", "stop", "unwatch", "watch"], "{reached:?}");
}

// Negative controls: each mutant restores what the executor did before #2503.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watch_rejects_each_mutant() {
  let mutants = [
    // Another reference to the same remote actor misses its entry.
    TraceMutant::<RemoteTables> {
      name: "remote-keys-by-endpoint",
      from: "else (ref.id, 0)",
      to: "else (ref.id, ref.endpoint)",
      differs: |model, executor| {
        model.watching.len() > executor.watching.len() || model.watched_by.len() > executor.watched_by.len()
      },
    },
    // The same watchers are told, the local ones first.
    TraceMutant {
      name: "local-watchers-first",
      from: "pure val Passes: List[bool] = [false, true]",
      to: "pure val Passes: List[bool] = [true, false]",
      differs: |model, executor| {
        let locality = |tables: &RemoteTables| tables.told.iter().map(|group| group.is_local).collect::<Vec<_>>();
        locality(model) == [true, false]
          && locality(executor) == [false, true]
          && model.told.iter().rev().eq(&executor.told)
      },
    },
  ];
  let name = "remote_watch_rejects_each_mutant";
  assert_rejects_mutants(name, SPEC, MAIN, BOUNDS, &mutants, || RemoteDriver::new(Rc::default()));
}
