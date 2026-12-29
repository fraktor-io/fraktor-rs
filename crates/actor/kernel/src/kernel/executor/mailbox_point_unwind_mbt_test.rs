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

//! Exercises the cross-thread send during pool creation in `mailbox_point_unwind_boundary.qnt`.

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::mem;
use std::{
  io,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Mutex,
  thread,
};

use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::mailbox_close_unwind_test::{panic_on_empty, PanickingDrains, DRAIN_FAILURE};
use super::pooled_ticket_test::executor_with;
use super::{Executor, Props};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::dispatch::message_queue::{MessageQueue, MessageQueueFactory};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{assert_all_rejected, rejected_as_named, ChannelBoundary};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/mailbox_point_unwind_boundary.qnt";
const GATHER_FAILURE: &str = "the sender's queue fails to dequeue";

#[derive(Default)]
struct SendBeforeFirstRouteeStarts(Mutex<Vec<(ActorRef, Weak<dyn MessageQueue>)>>);

impl MessageQueueFactory for SendBeforeFirstRouteeStarts {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let owner = owner.expect("each routee owns its queue");
    let first = self.0.lock().unwrap().first().map(|(actor, _)| actor.clone());
    let queue: Arc<dyn MessageQueue> = match first {
      | None => PanickingDrains.create_queue(Some(owner), None, locks),
      | Some(first) if first == *owner => panic_on_empty(locks, GATHER_FAILURE),
      | Some(first) => {
        thread::spawn(move || first.tell("early", first.no_sender())).join().expect("the sender returns");
        PanickingDrains.create_queue(Some(owner), None, locks)
      },
    };
    self.0.lock().unwrap().push((owner.clone(), Arc::downgrade(&queue)));
    queue
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Pending,
  GatherFailed,
  DrainFailed,
  Reused,
  StillReserved,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Observed {
  outcome: Outcome,
  open: bool,
  retained: bool,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Seen {
  state: Observed,
}

struct Attempt {
  executor: Arc<Executor>,
  made: Vec<(ActorRef, Weak<dyn MessageQueue>)>,
  outcome: Outcome,
}

impl Attempt {
  fn spawn_pool() -> Self {
    let dispatchers = Dispatchers::with_defaults()
      .with_config_if_absent(DispatcherConfig { id: "calling".into(), kind: DispatcherKind::CallingThread });
    let executor =
      executor_with("GatherUnwind", &Arc::new(ChannelBoundary::new()), dispatchers, Arc::new(SpinLockFactory));
    let queues = Arc::new(SendBeforeFirstRouteeStarts::default());
    let mut settings = DispatchSettings::new();
    settings.set_dispatcher_mailbox_kind("calling", MailboxKind::Custom(queues.clone(), MailboxSemantics::Unbounded));
    executor.set_dispatch_settings(settings);
    let props = Props::empty().with_dispatcher("calling").with_router(RouterConfig::new(PoolKind::RoundRobin, 2));

    let result = catch_unwind(AssertUnwindSafe(|| executor.try_spawn_user(props, Some("pool"))));
    let made = mem::take(&mut *queues.0.lock().unwrap());
    assert_eq!(made.len(), 3, "two routees and the sender's queue");
    let outcome = match result {
      | Ok(Err(ActorCreationError::Configuration(error))) => {
        assert_eq!(error.with_cause_ref::<String, _>(String::clone).unwrap().as_deref(), Some(GATHER_FAILURE));
        Outcome::GatherFailed
      },
      | Err(payload) => {
        assert_eq!(payload.downcast_ref::<String>().map(String::as_str), Some(DRAIN_FAILURE));
        Outcome::DrainFailed
      },
      | Ok(other) => panic!("expected a failure gathering the first routee, got {other:?}"),
    };
    Self { executor, made, outcome }
  }

  fn retry(&mut self) {
    self.outcome = match self.executor.try_spawn_user(Props::empty(), Some("pool")) {
      | Ok(_) => Outcome::Reused,
      | Err(_) => Outcome::StillReserved,
    };
  }

  fn observe(&self) -> Observed {
    Observed {
      outcome: self.outcome,
      open: self.made.iter().any(|(actor, _)| !actor.mailbox_is_closed()),
      retained: self.made.iter().any(|(_, queue)| queue.upgrade().is_some()),
    }
  }
}

#[test]
fn a_panicking_gather_closes_the_unpublished_mailbox_even_when_drain_panics() {
  let mut attempt = Attempt::spawn_pool();
  assert_eq!(attempt.outcome, Outcome::GatherFailed);
  for (actor, queue) in &attempt.made {
    assert!(actor.mailbox_is_closed(), "{actor} still has an open mailbox");
    assert!(queue.upgrade().is_none(), "{actor} still holds a queue");
  }
  attempt.retry();
  assert_eq!(attempt.outcome, Outcome::Reused);
}

#[derive(Default)]
struct PointDriver(Option<Attempt>);

impl State<PointDriver> for Seen {
  fn from_driver(driver: &PointDriver) -> MbtResult<Self> {
    let state = match &driver.0 {
      | None => Observed { outcome: Outcome::Pending, open: false, retained: false },
      | Some(attempt) => attempt.observe(),
    };
    Ok(Self { state })
  }
}

impl ReplayDriver for PointDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    match step.action_taken() {
      | "init" => self.0 = None,
      | "pointFails" | "mutantKeepsQueue" | "mutantLosesCause" => self.0 = Some(Attempt::spawn_pool()),
      | "retry" => self.0.as_mut().ok_or_else(|| io::Error::other("retry before pool creation"))?.retry(),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PointDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("mailbox_point_unwind_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(1),
    max_steps: Some(if step == "step" { 2 } else { 1 }),
    seed: String::from("0x3553"),
  };
  let config = Config { test_name: format!("mailbox_point_unwind {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn rejects_each_mutant(mode: ReplayMode) {
  let keeps = "mutantKeepsQueue";
  let loses = "mutantLosesCause";
  assert_all_rejected([
    rejected_as_named(
      keeps,
      PointDriver::default(),
      Some(keeps),
      |model, system| {
        model.state == Observed { outcome: Outcome::GatherFailed, open: true, retained: true }
          && system.state == Observed { outcome: Outcome::GatherFailed, open: false, retained: false }
      },
      |driver| replay(keeps, driver, mode),
    ),
    rejected_as_named(
      loses,
      PointDriver::default(),
      Some(loses),
      |model, system| {
        model.state == Observed { outcome: Outcome::DrainFailed, open: false, retained: false }
          && system.state == Observed { outcome: Outcome::GatherFailed, open: false, retained: false }
      },
      |driver| replay(loses, driver, mode),
    ),
  ]);
}

#[test]
fn mailbox_point_unwind_matches_the_cached_walk() {
  replay("step", PointDriver::default(), ReplayMode::Cache).unwrap();
}

#[test]
fn mailbox_point_unwind_rejects_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_point_unwind_matches_quint_spec() {
  replay("step", PointDriver::default(), ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")).unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_point_unwind_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
