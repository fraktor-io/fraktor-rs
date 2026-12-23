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

//! Replays the team of `mailbox_ownership.qnt` against the two members of a `BalancingPool`.

use std::{
  collections::BTreeMap,
  sync::mpsc::Sender,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dispatch_settings::DispatchSettings, supervision::Directive},
  routing::{
    management::{GetRoutees, Routees},
    router_config::{PoolKind, RouterConfig},
    Routee,
  },
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::{runner::run_test, Result};

use crate::{
  cast::{Command, Event, House, Note, Pool, Work, Worker, GENEROUS},
  replay::{Outcome, Picks, Replay, SharedLog, Stage, Walks},
  separate_mailboxes::{Item, Seen},
};

struct Members {
  /// The members as the spec names them. Any member may take the first message, so the names are
  /// known only when it begins.
  names: BTreeMap<String, ActorRef>,
  refs: Vec<ActorRef>,
  controls: BTreeMap<String, Sender<Command>>,
  sent: BTreeMap<String, i64>,
  house: House,
}

impl Members {
  fn new(pool: Pool, limit: Duration) -> Result<Self> {
    let mut house = House::open(pool.dispatchers(), DispatchSettings::new(), limit);
    let router = RouterConfig::new(PoolKind::Balancing, 2).with_supervisor_strategy(house.reports.asking_strategy());
    let team = house.system.actor_of(Worker::props(&house.reports).with_router(router));
    let reports = house.reports.clone();
    let listener = house.system.function_ref("routees", move |_, message| {
      let Some(routees) = message.downcast_ref::<Routees>() else { return };
      for routee in routees.routees() {
        let Routee::ActorRef(member) = routee else { panic!("a pool has actors as members, got {routee:?}") };
        reports.note(Note::Child(member.clone()));
      }
    });
    team.tell(GetRoutees, listener);
    let refs = vec![house.child()?, house.child()?];
    for member in &refs {
      house.watch(member)?;
    }
    Ok(Self { names: BTreeMap::new(), refs, controls: BTreeMap::new(), sent: BTreeMap::new(), house })
  }

  fn name_after_first_message(&mut self, first: &str, actor: &ActorRef) {
    let second = if first == "p" { "q" } else { "p" };
    for member in &self.refs {
      let name = if member == actor { first } else { second };
      self.names.insert(name.to_owned(), member.clone());
    }
  }

  fn target(&self, name: &str) -> ActorRef {
    self.names.get(name).unwrap_or(&self.refs[0]).clone()
  }
}

struct BalancingTeam {
  pool: Pool,
  limit: Duration,
  seen: Seen,
  members: Option<Members>,
}

impl BalancingTeam {
  fn new(pool: Pool, limit: Duration) -> Self {
    Self { pool, limit, seen: Seen::default(), members: None }
  }
}

impl Stage for BalancingTeam {
  type Observation = Seen;

  fn start(&mut self) -> Result<()> {
    self.seen = Seen::default();
    self.members = None;
    self.members = Some(Members::new(self.pool, self.limit)?);
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let team = self.members.as_mut().expect("a walk starts with `init`");
    let name = picks.name("actor");
    let target = team.target(&name);
    match action {
      | "beginMessage" => {
        let unnamed = team.names.is_empty();
        let began =
          team.house.pick_event(|event| matches!(event, Event::Began { actor, .. } if unnamed || *actor == target));
        if let Some(Event::Began { actor, work, control }) = began {
          if unnamed {
            team.name_after_first_message(&name, &actor);
          }
          self.seen.handled.entry(name.clone()).or_default().push(Item::from(work));
          team.controls.insert(name, control);
        }
      },
      | "sendTo" => {
        let sent = team.sent.entry(name.clone()).or_default();
        target.tell(Work { name, nth: *sent }, target.no_sender());
        *sent += 1;
      },
      | "returnFrom" => team.controls.remove(&name).expect("the handler runs").send(Command::Return)?,
      | "failIn" => {
        team.controls.remove(&name).expect("the handler runs").send(Command::Fail)?;
        team.house.await_failure(&target)?;
      },
      | "resumeActor" => team.house.decide(&target, Directive::Resume)?,
      | "stopIn" => {
        let control = team.controls.remove(&name).expect("the handler runs");
        control.send(Command::StopItself)?;
        team.house.done()?;
        control.send(Command::Return)?;
        team.house.pick_event(|event| matches!(event, Event::Stopped { actor } if *actor == target));
      },
      | other => panic!("no actor performs `{other}`"),
    }
    for (recipient, work) in team.house.letters() {
      let (name, _) = team.names.iter().find(|(_, actor)| **actor == recipient).expect("the recipient is known");
      self.seen.dead_letters.entry(name.clone()).or_default().push(Item::from(work));
    }
    Ok(())
  }

  fn observation(&self) -> Seen {
    self.seen.clone()
  }
}

/// The part of the team that needs no shared mailbox. The fix of #70 changes `step` to
/// `settledTeamStep`, which also lets a free member take the message of a busy one.
const WALKS: Walks =
  Walks { spec: "mailbox_ownership", init: "init", step: "oneBusyMemberStep", count: 150, steps: 25 };
const ACTIONS: [&str; 7] = ["init", "beginMessage", "sendTo", "returnFrom", "failIn", "resumeActor", "stopIn"];

fn replay(stage: BalancingTeam, walks: Walks) -> Outcome {
  let log = SharedLog::default();
  let replayed = run_test(Replay::new(stage, &log), walks.config());
  Outcome::new(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_balancing_team_on_a_fork_join_pool_agrees_while_one_member_is_busy() {
  replay(BalancingTeam::new(Pool::ForkJoin, GENEROUS), WALKS).assert_agreement(&ACTIONS);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_balancing_team_on_a_thread_pool_agrees_while_one_member_is_busy() {
  replay(BalancingTeam::new(Pool::ThreadPool, GENEROUS), WALKS).assert_agreement(&ACTIONS);
}

/// Shows a known defect, not wanted behaviour. In Pekko the members of a `BalancingPool` share one
/// mailbox, so the free member takes a message that was sent to the busy one
/// (`teamMemberTakesTheMessageOfABusyOneTest` in the spec). Here each member has a mailbox of its own
/// (#19, #70). The fix of #70 deletes this test and replays the whole team model instead, see `WALKS`.
#[test]
fn known_defect_70_a_free_member_leaves_the_message_of_a_busy_one() {
  for pool in [Pool::ForkJoin, Pool::ThreadPool] {
    let mut team = Members::new(pool, GENEROUS).expect("the members start");
    let busy = team.refs[0].clone();
    let began = |event: &Event| matches!(event, Event::Began { .. });
    let work = |nth| Work { name: "p".to_owned(), nth };

    busy.tell(work(0), busy.no_sender());
    let Some(Event::Began { actor, control, .. }) = team.house.pick_event(began) else { panic!("nobody begins") };
    assert_eq!(actor, busy);
    busy.tell(work(1), busy.no_sender());

    // Pekko: the free member begins the second message now.
    let nothing_until = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_millis(300));
    assert!(team.house.next_event(nothing_until).is_none(), "the free member took the message: #70 is fixed");

    control.send(Command::Return).expect("the handler waits for a command");
    let Some(Event::Began { actor, work, .. }) = team.house.pick_event(began) else { panic!("nobody begins") };
    assert_eq!((actor, work.nth), (busy, 1));
  }
}
