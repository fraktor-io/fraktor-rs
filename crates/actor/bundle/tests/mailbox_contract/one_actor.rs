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

//! Replays `mailbox_contract.qnt` against one actor with a parent, two senders and a watcher.

use std::{
  collections::{BTreeMap, BTreeSet},
  result,
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::DispatchSettings,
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
  cast::{Answers, Command, Decision, Event, House, Note, Pool, Reports, Work, Worker},
  replay::{
    assert_each_is_caught, Broken, Observation, Outcome, Pending, Picks, Place, Replay, SharedLog, Stage, Walks,
    UNASKED,
  },
};

const OBSERVED: &str = "observed";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Item {
  from: String,
  nth: i64,
}

impl From<Work> for Item {
  fn from(work: Work) -> Self {
    Self { from: work.name, nth: work.nth }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  /// Sends that have been called and have not returned.
  sending: BTreeSet<Item>,
  running: BTreeSet<Item>,
  handled: Vec<Item>,
  dead_letters: Vec<Item>,
  stopped: bool,
}

/// How many messages may have begun in total.
#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Allowance {
  NoLimit,
  UpTo(usize),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
  observed: Seen,
  stop_asked: bool,
  allowance: Allowance,
}

#[derive(Deserialize)]
pub(crate) struct Model {
  s: Contract,
  waiting: Vec<Item>,
}

impl Observation for Seen {
  type Model = Model;

  /// `canBegin` and `mayStop` of the spec.
  fn of_spec(Model { s, waiting }: Model) -> (Self, Vec<Pending>) {
    let may_begin = match s.allowance {
      | Allowance::NoLimit => true,
      | Allowance::UpTo(limit) => s.observed.handled.len() < limit,
    };
    let is_free = s.observed.running.is_empty() && !s.observed.stopped;
    let waiting: Vec<Work> = waiting.into_iter().map(|item| Work { name: item.from, nth: item.nth }).collect();
    let mut pending = Vec::new();
    if is_free && may_begin {
      let begins = |work: &Work| Pending::Begins { actor: Some(OBSERVED.to_owned()), work: work.clone() };
      pending.extend(waiting.first().map(begins));
    }
    if is_free && s.stop_asked {
      pending.extend(waiting.into_iter().map(Pending::Letter));
      pending.push(Pending::Stops);
    }
    (s.observed, pending)
  }

  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("sending", self.sending != other.sending),
      ("running", self.running != other.running),
      ("handled", self.handled != other.handled),
      ("deadLetters", self.dead_letters != other.dead_letters),
      ("stopped", self.stopped != other.stopped),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

/// What the parent of the observed actor is told to do.
enum Order {
  Spawn,
  StopChild,
  Fail,
}

struct Parent {
  reports: Reports,
  child: Option<ActorRef>,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Spawn) => {
        let child = context.actor_of(Worker::props(&self.reports), OBSERVED).expect("the name is free");
        self.child = Some(child.clone());
        self.reports.note(Note::Child(child));
      },
      | Some(Order::StopChild) => {
        context.stop(self.child.as_ref().expect("the child exists"));
        self.reports.note(Note::Done);
      },
      | Some(Order::Fail) => return Err(ActorError::message("the replay lets the parent fail")),
      | None => {},
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.reports.asking_strategy()
  }
}

/// Creates the parent, so that its failure is decided by the replay too.
struct Grandparent(Reports);

struct SpawnParent;

impl Actor for Grandparent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<SpawnParent>().is_some() {
      let reports = self.0.clone();
      let parent = Props::new(move || Parent { reports: reports.clone(), child: None });
      self.0.note(Note::Child(context.actor_of(parent, "parent").expect("the name is free")));
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.0.asking_strategy()
  }
}

struct SendTo {
  target: ActorRef,
  work: Work,
}

struct SendingActor(Reports);

impl Actor for SendingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(SendTo { target, work }) = message.downcast_ref::<SendTo>() {
      context.tell(target, work.clone());
      self.0.note(Note::Done);
    }
    Ok(())
  }
}

struct Family {
  /// The handler that runs. Dropping it lets the handler return.
  control: Option<Answers<Command>>,
  /// The failure of the parent that is not decided yet.
  parent_failure: Option<Decision>,
  sent: BTreeMap<String, i64>,
  senders: BTreeMap<String, ActorRef>,
  parent: ActorRef,
  child: ActorRef,
  house: House,
}

impl Family {
  fn new(pool: Pool) -> Result<Self> {
    let activity = Arc::<Activity>::default();
    let mut house = House::open(pool.dispatchers(&activity), DispatchSettings::new(), activity);
    let reports = house.reports.clone();
    let grandparent = house.system.actor_of(Props::new({
      let reports = reports.clone();
      move || Grandparent(reports.clone())
    }));
    grandparent.tell(SpawnParent, grandparent.no_sender());
    let parent = house.child()?;
    parent.tell(Order::Spawn, parent.no_sender());
    let child = house.child()?;
    house.watch(&child)?;
    let senders = ["a", "b"].map(|name| {
      let reports = reports.clone();
      (name.to_owned(), house.system.actor_of(Props::new(move || SendingActor(reports.clone()))))
    });
    let senders = BTreeMap::from(senders);
    Ok(Self { control: None, parent_failure: None, sent: BTreeMap::new(), senders, parent, child, house })
  }

  /// Lets another actor send, and waits for the return of the send. A sender that is held back
  /// shows as a send that has not returned.
  fn send(&mut self, seen: &mut Seen, from: &str) -> Result<()> {
    let sent = self.sent.entry(from.to_owned()).or_default();
    let work = Work { name: from.to_owned(), nth: *sent };
    *sent += 1;
    let sender = &self.senders[from];
    let item = Item::from(work.clone());
    seen.sending.insert(item.clone());
    sender.tell(SendTo { target: self.child.clone(), work }, sender.no_sender());
    if self.house.done().is_ok() {
      seen.sending.remove(&item);
    }
    if seen.stopped {
      self.watch_until(seen, |event| matches!(event, Event::Letter { .. }))?;
    }
    Ok(())
  }

  fn order_parent(&self, order: Order) {
    self.parent.tell(order, self.parent.no_sender());
  }

  fn command(&self, command: Command) -> Result<()> {
    Ok(self.control.as_ref().expect("a handler runs").send(command)?)
  }

  /// Records what the system shows until it rests, in that order, but nothing after an event that
  /// `last` accepts.
  fn watch_until(&mut self, seen: &mut Seen, last: impl Fn(&Event) -> bool) -> Result<()> {
    self.house.await_rest()?;
    while let Some(event) = self.house.reported_event() {
      let is_last = last(&event);
      self.record(seen, event);
      if is_last {
        break;
      }
    }
    Ok(())
  }

  fn record(&mut self, seen: &mut Seen, event: Event) {
    match event {
      | Event::Began { actor, work, control } => {
        assert_eq!(actor, self.child);
        let item = Item::from(work);
        seen.running.insert(item.clone());
        seen.handled.push(item);
        self.control = Some(control);
      },
      | Event::Ended => {
        seen.running.clear();
        self.control = None;
      },
      | Event::Letter { recipient, work } => {
        assert_eq!(recipient, self.child);
        seen.dead_letters.push(Item::from(work));
      },
      | Event::Stopped { actor } => {
        assert_eq!(actor, self.child);
        seen.stopped = true;
      },
    }
  }
}

struct OneActor {
  pool: Pool,
  seen: Seen,
  family: Option<Family>,
}

impl OneActor {
  fn new(pool: Pool) -> Self {
    Self { pool, seen: Seen::default(), family: None }
  }
}

impl Stage for OneActor {
  type Observation = Seen;

  fn start(&mut self) -> Result<()> {
    self.seen = Seen::default();
    self.family = None;
    self.family = Some(Family::new(self.pool)?);
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let family = self.family.as_mut().expect("a walk starts with `init`");
    let seen = &mut self.seen;
    let began = |event: &Event| matches!(event, Event::Began { .. });
    let ended = |event: &Event| matches!(event, Event::Ended);
    let stopped = |event: &Event| matches!(event, Event::Stopped { .. });
    match action {
      | "messageBegins"
      | "beginBugSecondHandler"
      | "beginBugNewestFirst"
      | "beginBugOtherSenderFirst"
      | "beginBugIgnoresHold" => family.watch_until(seen, began)?,
      | "actorStops" | "stopBugDropsWaiting" | "stopBugReversesLetters" | "stopBugDuringHandler" => {
        family.watch_until(seen, stopped)?;
      },
      | "sendMessage"
      | "sendBugAddsAMessage"
      | "sendBugWaitsForHandler"
      | "sendBugWaitsForSupervisor"
      | "sendBugToTheStoppedIsSilent" => {
        family.send(seen, &picks.name("from"))?;
      },
      | "handlerReturns" => {
        family.command(Command::Return)?;
        family.watch_until(seen, ended)?;
      },
      | "handlerFails" | "failBugAllowsOneMore" => {
        family.command(Command::Fail)?;
        family.watch_until(seen, ended)?;
      },
      | "supervisorResumes" | "resumeBugStaysAsleep" => family.house.decision()?.answer(Directive::Resume)?,
      | "supervisorRestarts" | "restartBugHandsOverAgain" | "restartBugEmptiesMailbox" => {
        family.house.decision()?.answer(Directive::Restart)?;
      },
      | "supervisorStops" => family.house.decision()?.answer(Directive::Stop)?,
      | "actorStopsItself" => {
        family.command(Command::StopItself)?;
        family.house.done()?;
      },
      | "parentStopsActor" => {
        family.order_parent(Order::StopChild);
        family.house.done()?;
      },
      | "parentFails" => {
        family.order_parent(Order::Fail);
        family.parent_failure = Some(family.house.decision()?);
      },
      | "parentResumes" | "parentResumesBugEndsBothReasons" => {
        family.parent_failure.take().expect("the parent has failed").answer(Directive::Resume)?;
      },
      | other => panic!("no actor performs `{other}`"),
    }
    Ok(())
  }

  fn observation(&self) -> Seen {
    self.seen.clone()
  }

  fn house(&mut self) -> &mut House {
    &mut self.family.as_mut().expect("a walk starts with `init`").house
  }

  fn name_of(&self, actor: &ActorRef) -> Option<String> {
    let family = self.family.as_ref().expect("a walk starts with `init`");
    assert_eq!(*actor, family.child);
    Some(OBSERVED.to_owned())
  }
}

const WALKS: Walks = Walks { spec: "mailbox_contract", init: "init", step: "settledStep", count: 150, steps: 25 };

fn replay(stage: OneActor, walks: Walks) -> Outcome {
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

fn assert_the_contract_holds(pool: Pool) {
  let actions = [
    "init",
    "messageBegins",
    "actorStops",
    "sendMessage",
    "handlerReturns",
    "handlerFails",
    "supervisorResumes",
    "supervisorRestarts",
    "supervisorStops",
    "actorStopsItself",
    "parentStopsActor",
    "parentFails",
    "parentResumes",
  ];
  replay(OneActor::new(pool), WALKS).assert_agreement(&actions);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn one_actor_on_a_fork_join_pool_keeps_the_contract() {
  assert_the_contract_holds(Pool::ForkJoin);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn one_actor_on_a_thread_pool_keeps_the_contract() {
  assert_the_contract_holds(Pool::ThreadPool);
}

const fn broken(step: &'static str, count: usize, caught: &'static [Place]) -> Broken {
  Broken { init: "init", step, count, caught }
}

/// Walks for a version that differs rarely, and for one that differs often.
const MANY: usize = 600;
const FEW: usize = 150;

/// The step relations add one broken action to the correct ones, so a walk can also begin
/// correctly.
const BROKEN: [Broken; 16] = [
  broken("any { settledStep, sendBugWaitsForHandler }", MANY, &[("sendBugWaitsForHandler", &["sending"])]),
  broken("any { settledStep, sendBugWaitsForSupervisor }", MANY, &[("sendBugWaitsForSupervisor", &["sending"])]),
  broken(
    "any { settledStep, sendBugAddsAMessage }",
    FEW,
    &[
      ("messageBegins", &["running", "handled"]),
      ("actorStops", &["deadLetters"]),
      ("handlerReturns", &[UNASKED]),
      ("supervisorResumes", &[UNASKED]),
      ("supervisorRestarts", &[UNASKED]),
      ("parentResumes", &[UNASKED]),
    ],
  ),
  broken("any { settledStep, beginBugSecondHandler }", FEW, &[("beginBugSecondHandler", &["running", "handled"])]),
  broken("any { settledStep, beginBugNewestFirst }", MANY, &[("beginBugNewestFirst", &["running", "handled"])]),
  broken(
    "any { settledStep, beginBugOtherSenderFirst }",
    MANY,
    &[("beginBugOtherSenderFirst", &["running", "handled"])],
  ),
  broken(
    "any { settledStep, beginBugIgnoresHold }",
    FEW,
    &[
      ("beginBugIgnoresHold", &["running", "handled"]),
      ("beginBugIgnoresHold", &["running", "handled", "deadLetters", "stopped"]),
    ],
  ),
  broken(
    "any { settledStep, failBugAllowsOneMore }",
    FEW,
    &[("messageBegins", &["running", "handled"]), ("messageBegins", &["running", "handled", "deadLetters", "stopped"])],
  ),
  broken(
    "any { settledStep, restartBugHandsOverAgain }",
    FEW,
    &[("messageBegins", &["running", "handled"]), ("restartBugHandsOverAgain", &[UNASKED])],
  ),
  broken("any { settledStep, restartBugEmptiesMailbox }", MANY, &[("restartBugEmptiesMailbox", &[UNASKED])]),
  broken(
    "any { settledStep, resumeBugStaysAsleep }",
    MANY,
    &[("resumeBugStaysAsleep", &[UNASKED]), ("sendMessage", &[UNASKED])],
  ),
  broken(
    "any { settledStep, parentResumesBugEndsBothReasons }",
    MANY,
    &[("messageBegins", &["running", "handled"]), ("messageBegins", &["running", "handled", "deadLetters", "stopped"])],
  ),
  broken("any { settledStep, stopBugDropsWaiting }", MANY, &[("stopBugDropsWaiting", &["deadLetters"])]),
  broken("any { settledStep, stopBugReversesLetters }", MANY, &[("stopBugReversesLetters", &["deadLetters"])]),
  broken(
    "any { settledStep, sendBugToTheStoppedIsSilent }",
    MANY,
    &[("sendBugToTheStoppedIsSilent", &["deadLetters"])],
  ),
  broken(
    "any { settledStep, stopBugDuringHandler }",
    FEW,
    &[("stopBugDuringHandler", &["stopped"]), ("stopBugDuringHandler", &["deadLetters", "stopped"])],
  ),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn one_actor_differs_from_each_broken_contract() {
  let walks = Walks { steps: 14, ..WALKS };
  assert_each_is_caught(walks, &BROKEN, |walks| replay(OneActor::new(Pool::ForkJoin), walks));
}

/// Shows that a send returns while the receiver is held: the replay has the only means to let the
/// handler return and to end the suspension, and it uses neither before the send has returned.
#[test]
fn a_send_returns_while_the_handler_is_blocked_and_while_the_actor_is_suspended() {
  for pool in [Pool::ForkJoin, Pool::ThreadPool] {
    let mut family = Family::new(pool).expect("the actors start");
    let mut seen = Seen::default();
    let began = |event: &Event| matches!(event, Event::Began { .. });

    family.send(&mut seen, "a").expect("the system rests");
    family.watch_until(&mut seen, began).expect("the system rests");
    family.send(&mut seen, "b").expect("the system rests");
    assert!(seen.sending.is_empty(), "a blocked handler holds back {:?}", seen.sending);
    assert_eq!(seen.running.len(), 1);

    family.command(Command::Fail).expect("the handler waits for a command");
    let decision = family.house.decision().expect("the supervisor asks for a decision");
    family.send(&mut seen, "a").expect("the system rests");
    assert!(seen.sending.is_empty(), "a suspended actor holds back {:?}", seen.sending);

    decision.answer(Directive::Resume).expect("the supervisor waits for the decision");
    family.watch_until(&mut seen, began).expect("the system rests");
    let handled: Vec<_> = seen.handled.iter().map(|item| (item.from.as_str(), item.nth)).collect();
    assert_eq!(handled, [("a", 0), ("b", 0)]);
  }
}
