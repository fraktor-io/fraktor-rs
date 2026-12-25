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

use std::{collections::BTreeMap, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dispatch_settings::DispatchSettings, supervision::Directive},
  routing::{
    management::{GetRoutees, Routees},
    router_config::{PoolKind, RouterConfig},
    Routee,
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::{runner::run_test, Result};

use crate::{
  activity::Activity,
  cast::{Answers, Command, Event, House, Note, Pool, Work, Worker},
  replay::{assert_each_is_caught, Broken, Outcome, Picks, Replay, SharedLog, Stage, Walks, UNASKED},
  separate_mailboxes::{Item, Seen},
};

struct Members {
  /// The members as the spec names them. Any member may take the first message, so the names are
  /// known only when it begins.
  names: BTreeMap<String, ActorRef>,
  refs: Vec<ActorRef>,
  controls: BTreeMap<String, Answers<Command>>,
  sent: BTreeMap<String, i64>,
  house: House,
}

impl Members {
  fn new(pool: Pool) -> Result<Self> {
    let activity = Arc::<Activity>::default();
    let mut house = House::open(pool.dispatchers(&activity), DispatchSettings::new(), activity);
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
  seen: Seen,
  members: Option<Members>,
}

impl BalancingTeam {
  fn new(pool: Pool) -> Self {
    Self { pool, seen: Seen::default(), members: None }
  }
}

impl Stage for BalancingTeam {
  type Observation = Seen;

  fn start(&mut self) -> Result<()> {
    self.seen = Seen::default();
    self.members = None;
    self.members = Some(Members::new(self.pool)?);
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let team = self.members.as_mut().expect("a walk starts with `init`");
    let name = picks.name("actor");
    let target = team.target(&name);
    match action {
      | "beginMessage" | "beginBugLeavesTheMessage" | "beginBugChangesTheMessage" => {
        let unnamed = team.names.is_empty();
        let began =
          team.house.pick_event(|event| matches!(event, Event::Began { actor, .. } if unnamed || *actor == target))?;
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
      | "stopIn" | "stopBugEmptiesTheTeam" => {
        let control = team.controls.remove(&name).expect("the handler runs");
        control.send(Command::StopItself)?;
        team.house.done()?;
        control.send(Command::Return)?;
        team.house.await_stop(&target)?;
      },
      | other => panic!("no actor performs `{other}`"),
    }
    for (recipient, work) in team.house.letters()? {
      let (name, _) = team.names.iter().find(|(_, actor)| **actor == recipient).expect("the recipient is known");
      self.seen.dead_letters.entry(name.clone()).or_default().push(Item::from(work));
    }
    Ok(())
  }

  fn observation(&self) -> Seen {
    self.seen.clone()
  }

  fn house(&mut self) -> &mut House {
    &mut self.members.as_mut().expect("a walk starts with `init`").house
  }

  fn name_of(&self, actor: &ActorRef) -> Option<String> {
    let team = self.members.as_ref().expect("a walk starts with `init`");
    team.names.iter().find(|(_, member)| *member == actor).map(|(name, _)| name.clone())
  }
}

const WALKS: Walks = Walks { spec: "mailbox_ownership", init: "init", step: "settledTeamStep", count: 150, steps: 25 };
const ACTIONS: [&str; 7] = ["init", "beginMessage", "sendTo", "returnFrom", "failIn", "resumeActor", "stopIn"];

fn replay(stage: BalancingTeam, walks: Walks) -> Outcome {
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
fn a_balancing_team_on_a_fork_join_pool_shares_one_mailbox() {
  replay(BalancingTeam::new(Pool::ForkJoin), WALKS).assert_agreement(&ACTIONS);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_balancing_team_on_a_thread_pool_shares_one_mailbox() {
  replay(BalancingTeam::new(Pool::ThreadPool), WALKS).assert_agreement(&ACTIONS);
}

const BROKEN: [Broken; 4] = [
  Broken {
    init: "initBugMembersApart",
    step: "settledTeamStep",
    count: 60,
    caught: &[("sendTo", &[UNASKED]), ("returnFrom", &[UNASKED]), ("resumeActor", &[UNASKED])],
  },
  Broken {
    init: "init",
    step: "any { settledTeamStep, stopBugEmptiesTheTeam }",
    count: 600,
    caught: &[("resumeActor", &[UNASKED])],
  },
  Broken {
    init: "init",
    step: "any { settledTeamStep, beginBugLeavesTheMessage }",
    count: 30,
    caught: &[
      ("beginMessage", &["handled"]),
      ("beginBugLeavesTheMessage", &["handled"]),
      ("returnFrom", &[UNASKED]),
      ("resumeActor", &[UNASKED]),
    ],
  },
  Broken {
    init: "init",
    step: "any { settledTeamStep, beginBugChangesTheMessage }",
    count: 60,
    caught: &[("beginBugChangesTheMessage", &["handled"])],
  },
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_balancing_team_differs_from_each_broken_team() {
  assert_each_is_caught(WALKS, &BROKEN, |walks| replay(BalancingTeam::new(Pool::ForkJoin), walks));
}
