// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `persistence_recovery_permitter_contract.qnt` against the real [`RecoveryPermitter`] actor
//! (#2796).

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, PoisonPill, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup},
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit, ReturnRecoveryPermit},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_recovery_permitter_contract.qnt";
const MAX_PERMITS: usize = 2;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct ObservedGrants {
  granted: Vec<i64>,
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }
}

struct RequesterActor {
  id: i64,
  grants: Arc<Mutex<Vec<i64>>>,
}

impl Actor for RequesterActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<RecoveryPermitGranted>() {
      self.grants.lock().expect("grants").push(self.id);
    }
    Ok(())
  }
}

struct PermitterWorld {
  system: ActorSystem,
  permitter: ActorRef,
  actors: BTreeMap<i64, ActorRef>,
  grants: Arc<Mutex<Vec<i64>>>,
}

impl PermitterWorld {
  fn new() -> Self {
    let setup =
      ActorSystemSetup::empty().with_setup(PersistenceSetup::new().with_max_concurrent_recoveries(MAX_PERMITS));
    let mut system = ActorSystem::with_setup("PermitterMbt", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let permitter = Persistence::get(&system.downgrade()).expect("persistence").recovery_permitter();
    let grants = Arc::new(Mutex::new(Vec::new()));
    let mut actors = BTreeMap::new();
    for id in 1..=4 {
      let grants = Arc::clone(&grants);
      let actor = system.actor_of(Props::new(move || RequesterActor { id, grants: Arc::clone(&grants) }));
      actors.insert(id, actor);
    }
    system.run_until_idle();
    Self { system, permitter, actors, grants }
  }

  fn request(&mut self, id: i64) {
    let actor = self.actors.get(&id).expect("actor").clone();
    self.permitter.tell(RequestRecoveryPermit, actor);
    self.system.run_until_idle();
  }

  fn return_permit(&mut self, id: i64) {
    let actor = self.actors.get(&id).expect("actor").clone();
    self.permitter.tell(ReturnRecoveryPermit, actor);
    self.system.run_until_idle();
  }

  fn terminate(&mut self, id: i64) {
    let actor = self.actors.get(&id).expect("actor").clone();
    actor.tell(PoisonPill, actor.no_sender());
    self.system.run_until_idle();
  }

  fn observed(&self) -> ObservedGrants {
    ObservedGrants { granted: self.grants.lock().expect("grants").clone() }
  }
}

#[derive(Default)]
struct PermitterDriver {
  world: Option<PermitterWorld>,
}

impl PermitterDriver {
  fn world(&mut self) -> &mut PermitterWorld {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for PermitterDriver {
  type State = ObservedGrants;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(PermitterWorld::new()),
      | "Request" => self.world().request(pick(step, "actor")),
      | "Return" => self.world().return_permit(pick(step, "actor")),
      | "Terminate" => self.world().terminate(pick(step, "actor")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(ObservedGrants::default, PermitterWorld::observed))
  }
}

impl Driver for PermitterDriver {
  type State = ObservedGrants;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<PermitterDriver> for ObservedGrants {
  fn from_driver(driver: &PermitterDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_permitter_follows_the_model() {
  let runs = [
    ("fifoGrantAndReturnTest", 9),
    ("terminatePendingDoesNotFreePermitTest", 9),
    ("terminateHolderFreesPermitTest", 7),
  ];
  replay_mbt(SPEC, &runs, PermitterDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_permitter_rejects_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugExceedsMaxPermits",
      run: "fifoGrantAndReturnTest",
      edits: &[("if (permitter.used >= MAX_PERMITS)", "if (permitter.used > MAX_PERMITS)")],
      violates: ("usedWithinBounds", "request"),
      diverges: "fifoGrantAndReturnTest step 3 Request.granted: expected [1,2,3], got [1,2]",
    },
    Mutant {
      name: "BugHolderTerminationForgetsRelease",
      run: "terminateHolderFreesPermitTest",
      edits: &[("else\n      become(releasePermit(permitter, actor)),", "else\n      become({ ...permitter, holders: permitter.holders.exclude(Set(actor)) }),")],
      violates: ("usedMatchesHolders", "terminate"),
      diverges: "terminateHolderFreesPermitTest step 4 Terminate.granted: expected [1,2], got [1,2,3]",
    },
    Mutant {
      name: "BugPendingTerminationReleasesPermit",
      run: "terminatePendingDoesNotFreePermitTest",
      edits: &[(
        "if (pendingSet(permitter).contains(actor))\n      become({ ...permitter, pending: permitter.pending.select(a => a != actor) })",
        "if (pendingSet(permitter).contains(actor))\n      become(grantNext({ ...permitter, used: permitter.used - 1, pending: permitter.pending.select(a => a != actor) }))",
      )],
      violates: ("usedMatchesHolders", "terminate"),
      diverges: "terminatePendingDoesNotFreePermitTest step 5 Terminate.granted: expected [1,2,4], got [1,2]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, PermitterDriver::default);
}
