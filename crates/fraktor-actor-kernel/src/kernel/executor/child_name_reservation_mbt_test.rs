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

//! Replays the runs of `crates/fraktor-actor/specs/child_name_reservation.qnt` against
//! one parent of a real system (#2326).
//!
//! Each step runs in the parent's own receive, through `receive_directly`, so
//! a stop it asks for stays in flight until the `settle` step runs the
//! system. The view is what the parent's context answers for `child(name)`
//! and `children()`, what the system resolves at each child's path, and which
//! incarnation an `ActorSelection` from the root delivers to: the selection
//! walks the children by name and puts a mark in the mailbox of the child it
//! finds, which the step reads without running the system.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::mem;

use fraktor_actor_port::supervision::RunOutcome;
use itf::from_str;
use serde::Deserialize;
use spin::Mutex;

use super::Executor;
use crate::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

const NAMES: [&str; 2] = ["a", "b"];
const NONE: i64 = -1;
const NO_REPLY: i64 = -2;
const REJECTED: i64 = -1;

#[derive(Clone, Copy, Debug)]
enum Command {
  Spawn(usize),
  Stop(usize),
  Settle,
}

impl Command {
  fn parse(action: &str) -> Self {
    let argument = |verb: &str| {
      action.strip_prefix(verb).and_then(|rest| rest.strip_prefix('(')).and_then(|rest| rest.strip_suffix(')'))
    };
    let name = |index: &str| {
      let index: usize = index.parse().expect("a Quint name index");
      assert!(index < NAMES.len(), "a Quint name index out of range: {index}");
      index
    };
    if action == "settle" {
      return Self::Settle;
    }
    if let Some(index) = argument("spawn") {
      return Self::Spawn(name(index));
    }
    match argument("stop") {
      | Some(index) => Self::Stop(name(index)),
      | None => panic!("unknown child name reservation action {action}"),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct View {
  child: Vec<i64>,
  children: Vec<i64>,
  resolved: Vec<i64>,
  selected: Vec<i64>,
}

/// The message a selection carries to the child it finds.
struct SelectionMark;

#[derive(Clone, Copy)]
enum Request {
  Spawn(usize),
  Stop(usize),
  Observe,
}

#[derive(Default)]
struct Answer {
  spawned: Option<Result<ActorRef, ()>>,
  child: Vec<Option<ActorRef>>,
  children: Vec<ActorRef>,
}

type Answers = Arc<Mutex<Answer>>;

struct Parent {
  answers: Answers,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(request) = message.downcast_ref::<Request>().copied() else {
      return Ok(());
    };
    let mut answer = self.answers.lock();
    match request {
      | Request::Spawn(index) => answer.spawned = Some(context.actor_of(Props::empty(), NAMES[index]).map_err(|_| ())),
      | Request::Stop(index) => {
        let child = context.child(NAMES[index]).expect("a stopped name holds a child");
        context.stop(&child);
      },
      | Request::Observe => {
        answer.child = NAMES.iter().map(|name| context.child(name)).collect();
        answer.children = context.children();
      },
    }
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  parent: ActorRef,
  answers: Answers,
  incarnations: Vec<ActorRef>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("ChildNames", Arc::new(ChannelBoundary::new()));
    let answers: Answers = Arc::new(Mutex::new(Answer::default()));
    let recorded = Arc::clone(&answers);
    let parent = system.actor_of(Props::new(move || Parent { answers: Arc::clone(&recorded) }));
    system.run_until_idle();
    Self { system, parent, answers, incarnations: Vec::new() }
  }

  fn ask(&self, request: Request) -> Answer {
    let outcome =
      self.system.downgrade().receive_directly(&self.parent, Message::new(request), self.system.dead_letters());
    assert!(matches!(outcome, RunOutcome::Completed), "the parent ran the request");
    mem::take(&mut *self.answers.lock())
  }

  fn apply(&mut self, command: Command) -> i64 {
    match command {
      | Command::Spawn(index) => match self.ask(Request::Spawn(index)).spawned.expect("a spawn answers") {
        | Ok(child) => {
          self.incarnations.push(child);
          self.number(self.incarnations.last())
        },
        | Err(()) => REJECTED,
      },
      | Command::Stop(index) => {
        self.ask(Request::Stop(index));
        NO_REPLY
      },
      | Command::Settle => {
        self.system.run_until_idle();
        NO_REPLY
      },
    }
  }

  fn number(&self, actor: Option<&ActorRef>) -> i64 {
    actor
      .and_then(|actor| self.incarnations.iter().position(|made| made == actor))
      .map_or(NONE, |index| i64::try_from(index).expect("a small incarnation number"))
  }

  /// Returns which incarnation a selection of `path` from the root delivers
  /// to, by the one mailbox its mark lands in.
  fn selected(&self, path: &ActorPath) -> i64 {
    let queued = || -> Vec<usize> {
      Executor::lend(self.system.executor_for_test(), |executor| {
        self
          .incarnations
          .iter()
          .map(|child| executor.mailbox_of(child).map_or(0, |mailbox| mailbox.number_of_messages()))
          .collect()
      })
    };
    let before = queued();
    self.system.actor_selection(path).tell(SelectionMark, self.system.dead_letters());
    let after = queued();
    let grown: Vec<usize> = (0..self.incarnations.len()).filter(|index| after[*index] > before[*index]).collect();
    match grown.as_slice() {
      | [] => NONE,
      | [index] => self.number(self.incarnations.get(*index)),
      | several => panic!("one selection reached several incarnations {several:?}"),
    }
  }

  fn view(&self) -> View {
    let answer = self.ask(Request::Observe);
    let child = answer.child.iter().map(|child| self.number(child.as_ref())).collect();
    let children = answer
      .children
      .iter()
      .map(|child| {
        let name = String::from(child.path().name());
        let index = NAMES.iter().position(|known| *known == name).expect("a child under a known name");
        i64::try_from(index).expect("a small name index")
      })
      .collect();
    let parent_path = self.parent.path();
    let paths: Vec<ActorPath> = NAMES.iter().map(|name| parent_path.with_child(name)).collect();
    let resolved = paths.iter().map(|path| self.number(Some(&self.system.resolve_actor_ref(path)))).collect();
    let selected = paths.iter().map(|path| self.selected(path)).collect();
    View { child, children, resolved, selected }
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  reply: i64,
  holder: Vec<i64>,
  children: Vec<i64>,
}

impl Row {
  fn view(&self) -> View {
    View {
      child: self.holder.clone(),
      children: self.children.clone(),
      resolved: self.holder.clone(),
      selected: self.holder.clone(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Divergence {
  Reply { step: usize, expected: i64, observed: i64 },
  View { step: usize, expected: View, observed: View },
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Divergence>> {
  let mut rows = rows.into_iter();
  let init = rows.next().expect("the trace begins with init");
  assert_eq!(init.action, "init");
  let mut world = World::new();
  assert_eq!(init.reply, NO_REPLY);
  assert_eq!(world.view(), init.view());
  for (index, row) in rows.enumerate() {
    let step = index + 1;
    let observed = world.apply(Command::parse(&row.action));
    if observed != row.reply {
      return Err(Box::new(Divergence::Reply { step, expected: row.reply, observed }));
    }
    let observed = world.view();
    let expected = row.view();
    if observed != expected {
      return Err(Box::new(Divergence::View { step, expected, observed }));
    }
  }
  Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Runs {
  reserved_name_test: Option<Vec<Row>>,
  children_by_name_test: Option<Vec<Row>>,
  stopping_sole_child_test: Option<Vec<Row>>,
  reuse_both_names_test: Option<Vec<Row>>,
}

fn runs(fixture: &str, count: usize) -> Vec<(&'static str, Vec<Row>)> {
  let set: Runs = from_str(fixture).expect("decode child name reservation traces");
  let runs: Vec<_> = [
    ("reservedNameTest", set.reserved_name_test),
    ("childrenByNameTest", set.children_by_name_test),
    ("stoppingSoleChildTest", set.stopping_sole_child_test),
    ("reuseBothNamesTest", set.reuse_both_names_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect();
  assert_eq!(runs.len(), count);
  runs
}

fn view(child: [i64; 2], children: &[i64]) -> View {
  View { child: child.to_vec(), children: children.to_vec(), resolved: child.to_vec(), selected: child.to_vec() }
}

#[test]
fn child_name_reservation_replays_the_quint_runs() {
  let fixture = include_str!("../../../../fraktor-actor/tests/child_name_reservation_traces.json");
  for (name, rows) in runs(fixture, 4) {
    assert_eq!(replay(rows), Ok(()), "{name}");
  }
}

#[test]
fn child_name_reservation_rejects_the_quint_mutants() {
  let controls = [
    (
      include_str!("../../../../fraktor-actor/tests/child_name_reservation_stop_frees_name_traces.json"),
      Divergence::View { step: 4, expected: view([NONE, 1], &[1]), observed: view([0, 1], &[0, 1]) },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/child_name_reservation_termination_keeps_name_traces.json"),
      Divergence::View { step: 6, expected: view([0, 1], &[0, 1]), observed: view([NONE, 1], &[1]) },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/child_name_reservation_duplicate_accepted_traces.json"),
      Divergence::Reply { step: 2, expected: 1, observed: REJECTED },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/child_name_reservation_children_by_creation_traces.json"),
      Divergence::View { step: 2, expected: view([1, 0], &[1, 0]), observed: view([1, 0], &[0, 1]) },
    ),
  ];
  for (fixture, expected) in controls {
    for (name, rows) in runs(fixture, 1) {
      let actual = replay(rows).expect_err("the mutated trace must diverge");
      assert_eq!(*actual, expected, "{name}");
    }
  }
}
