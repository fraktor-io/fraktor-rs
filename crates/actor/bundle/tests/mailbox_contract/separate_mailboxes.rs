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

//! Replays the ordinary actors of `mailbox_ownership.qnt`: two actors with bounded mailboxes on one
//! dispatcher, each below a supervisor of its own.

use std::{
  collections::{BTreeMap, BTreeSet},
  result,
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout},
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::{runner::run_test, Result};
use serde::Deserialize;

use crate::{
  activity::Activity,
  cast::{Answers, Command, Event, House, Note, Pool, Reports, Work, Worker},
  replay::{
    assert_each_is_caught, Broken, Observation, Outcome, Pending, Picks, Replay, SharedLog, Stage, Walks, UNASKED,
  },
};

const BOUNDED: &str = "bounded-for-one";

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(crate) struct Item {
  recipient: String,
  nth: i64,
}

impl From<Work> for Item {
  fn from(work: Work) -> Self {
    Self { recipient: work.name, nth: work.nth }
  }
}

/// What the handler of each actor began, and the dead letters by the recipient they name.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Seen {
  pub(crate) handled: BTreeMap<String, Vec<Item>>,
  pub(crate) dead_letters: BTreeMap<String, Vec<Item>>,
}

impl Default for Seen {
  fn default() -> Self {
    let nothing = || ["a", "b", "p", "q"].map(|name| (name.to_owned(), Vec::new())).into();
    Self { handled: nothing(), dead_letters: nothing() }
  }
}

#[derive(Deserialize)]
struct Contract {
  observed: Seen,
  running: BTreeSet<String>,
  suspended: BTreeSet<String>,
  stopped: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Model {
  s: Contract,
  mailbox_of: BTreeMap<String, String>,
  waiting: BTreeMap<String, Vec<Item>>,
}

impl Observation for Seen {
  type Model = Model;

  /// `canBegin` of the spec for each actor.
  fn of_spec(Model { s, mailbox_of, waiting }: Model) -> (Self, Vec<Pending>) {
    let is_free = |actor: &String| ![&s.running, &s.suspended, &s.stopped].iter().any(|held| held.contains(actor));
    let begins = |(actor, mailbox): (&String, &String)| {
      let first = waiting[mailbox].first().filter(|_| is_free(actor))?;
      let work = Work { name: first.recipient.clone(), nth: first.nth };
      Some(Pending::Begins { actor: Some(actor.clone()), work })
    };
    let pending = mailbox_of.iter().filter_map(begins).collect();
    (s.observed, pending)
  }

  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [("handled", self.handled != other.handled), ("deadLetters", self.dead_letters != other.dead_letters)];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

struct Supervisor(Reports);

struct Spawn;

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<Spawn>().is_some() {
      let child = Worker::props(&self.0).with_mailbox(BOUNDED);
      self.0.note(Note::Child(context.actor_of(child, "observed").expect("the name is free")));
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.0.asking_strategy()
  }
}

struct Pair {
  controls: BTreeMap<String, Answers<Command>>,
  sent: BTreeMap<String, i64>,
  actors: BTreeMap<String, ActorRef>,
  house: House,
}

impl Pair {
  fn new(pool: Pool) -> Result<Self> {
    let mut settings = DispatchSettings::new();
    settings.define_mailbox(BOUNDED, MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
    let activity = Arc::<Activity>::default();
    let mut house = House::open(pool.dispatchers(&activity), settings, activity);
    let mut actors = BTreeMap::new();
    for name in ["a", "b"] {
      let reports = house.reports.clone();
      let supervisor = house.system.actor_of(Props::new(move || Supervisor(reports.clone())));
      supervisor.tell(Spawn, supervisor.no_sender());
      let actor = house.child()?;
      house.watch(&actor)?;
      actors.insert(name.to_owned(), actor);
    }
    Ok(Self { controls: BTreeMap::new(), sent: BTreeMap::new(), actors, house })
  }

  fn record_letters(&mut self, seen: &mut Seen) -> Result<()> {
    for (recipient, work) in self.house.letters()? {
      let (name, _) = self.actors.iter().find(|(_, actor)| **actor == recipient).expect("the recipient is known");
      seen.dead_letters.entry(name.clone()).or_default().push(Item::from(work));
    }
    Ok(())
  }
}

struct SeparateMailboxes {
  pool: Pool,
  /// Makes the system break the contract: a failed actor goes on before the replay resumes it.
  resumes_early: bool,
  seen: Seen,
  pair: Option<Pair>,
}

impl SeparateMailboxes {
  fn new(pool: Pool) -> Self {
    Self { pool, resumes_early: false, seen: Seen::default(), pair: None }
  }
}

impl Stage for SeparateMailboxes {
  type Observation = Seen;

  fn start(&mut self) -> Result<()> {
    self.seen = Seen::default();
    self.pair = None;
    self.pair = Some(Pair::new(self.pool)?);
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let pair = self.pair.as_mut().expect("a walk starts with `init`");
    let name = picks.name("actor");
    let target = pair.actors[&name].clone();
    match action {
      | "beginMessage" => {
        let began = pair.house.pick_event(|event| matches!(event, Event::Began { actor, .. } if *actor == target))?;
        if let Some(Event::Began { work, control, .. }) = began {
          self.seen.handled.entry(name.clone()).or_default().push(Item::from(work));
          pair.controls.insert(name, control);
        }
      },
      | "sendTo" => {
        let sent = pair.sent.entry(name.clone()).or_default();
        target.tell(Work { name, nth: *sent }, target.no_sender());
        *sent += 1;
        pair.record_letters(&mut self.seen)?;
      },
      | "returnFrom" => pair.controls.remove(&name).expect("the handler runs").send(Command::Return)?,
      | "failIn" => {
        pair.controls.remove(&name).expect("the handler runs").send(Command::Fail)?;
        pair.house.await_failure(&target)?;
        if self.resumes_early {
          pair.house.decide(&target, Directive::Resume)?;
        }
      },
      | "resumeActor" if self.resumes_early => {},
      | "resumeActor" => pair.house.decide(&target, Directive::Resume)?,
      | "stopIn" => {
        let control = pair.controls.remove(&name).expect("the handler runs");
        control.send(Command::StopItself)?;
        pair.house.done()?;
        control.send(Command::Return)?;
        pair.house.await_stop(&target)?;
        pair.record_letters(&mut self.seen)?;
      },
      | other => panic!("no actor performs `{other}`"),
    }
    Ok(())
  }

  fn observation(&self) -> Seen {
    self.seen.clone()
  }

  fn house(&mut self) -> &mut House {
    &mut self.pair.as_mut().expect("a walk starts with `init`").house
  }

  fn name_of(&self, actor: &ActorRef) -> Option<String> {
    let pair = self.pair.as_ref().expect("a walk starts with `init`");
    let (name, _) = pair.actors.iter().find(|(_, known)| *known == actor).expect("the actor is known");
    Some(name.clone())
  }
}

const WALKS: Walks = Walks { spec: "mailbox_ownership", init: "init", step: "settledStep", count: 150, steps: 25 };
const ACTIONS: [&str; 7] = ["init", "beginMessage", "sendTo", "returnFrom", "failIn", "resumeActor", "stopIn"];

fn replay(stage: SeparateMailboxes, walks: Walks) -> Outcome {
  let log = SharedLog::default();
  let replayed = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(walks.config()), Replay::new(stage, &log))
    } else {
      run_test(Replay::new(stage, &log), walks.config())
    }
  };
  Outcome::new(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_a_fork_join_pool_have_mailboxes_of_their_own() {
  replay(SeparateMailboxes::new(Pool::ForkJoin), WALKS).assert_agreement(&ACTIONS);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_a_thread_pool_have_mailboxes_of_their_own() {
  replay(SeparateMailboxes::new(Pool::ThreadPool), WALKS).assert_agreement(&ACTIONS);
}

const SHARED: Broken = Broken {
  init: "initBugOrdinaryActorsShare",
  step: "settledStep",
  count: 30,
  caught: &[
    ("beginMessage", &["handled"]),
    ("beginMessage", &["handled", UNASKED]),
    ("sendTo", &["deadLetters"]),
    ("stopIn", &["deadLetters"]),
  ],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_differ_from_actors_that_share_a_mailbox() {
  assert_each_is_caught(WALKS, &[SHARED], |walks| replay(SeparateMailboxes::new(Pool::ForkJoin), walks));
}

/// The actors begin the right messages in the right order, only too early. So the replay has to look at
/// what the system shows before the spec asks for it.
#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_handler_that_begins_before_the_resume_is_noticed() {
  let early = SeparateMailboxes { resumes_early: true, ..SeparateMailboxes::new(Pool::ForkJoin) };
  replay(early, WALKS).assert_divergence(&[("failIn", &[UNASKED]), ("sendTo", &[UNASKED])]);
}
