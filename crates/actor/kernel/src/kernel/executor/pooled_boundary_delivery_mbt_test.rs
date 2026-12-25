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

//! Real-path `quint-connect` MBT replaying
//! `specs/impl/pooled_boundary_delivery_impl.qnt` against a real pooled
//! [`Executor`] whose `/system` and `/` guardians run as real actors with
//! mailboxes on `pekko.actor.internal-dispatcher` (#2395, #2446).

use alloc::{borrow::ToOwned, boxed::Box, collections::BTreeMap, format, string::String, vec::Vec};
use core::cell::RefCell;
use core::mem;
use std::rc::Rc;
use std::sync::Mutex;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

use super::pooled_ticket_test::{executor_under, HeldPool};
use super::*;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::{
  mailbox::{AcquireCell, Mailbox, MailboxRun},
  Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::tests::{ChannelBoundary, StdLockFactory};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/pooled_boundary_delivery_impl.qnt";
const SEED: &str = "0x2395";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  at: BTreeMap<i64, String>,
  holding: BTreeMap<i64, i64>,
  sys_closed: bool,
  root_closed: bool,
  last_action: String,
}

impl ModelState {
  fn diff(&self, real: &Self) -> String {
    let mut parts = Vec::new();
    if self.at != real.at {
      parts.push(format!("at={:?} (model {:?})", real.at, self.at));
    }
    if self.holding != real.holding {
      parts.push(format!("holding={:?} (model {:?})", real.holding, self.holding));
    }
    if self.sys_closed != real.sys_closed {
      parts.push(format!("sys_closed={} (model {})", real.sys_closed, self.sys_closed));
    }
    if self.root_closed != real.root_closed {
      parts.push(format!("root_closed={} (model {})", real.root_closed, self.root_closed));
    }
    parts.join(", ")
  }
}

#[derive(Clone, Copy, Debug)]
struct Number(i64);

type Outcomes = Arc<Mutex<BTreeMap<i64, Vec<&'static str>>>>;

struct HeldDelivery {
  envelope_id: i64,
  mailbox: Arc<Mailbox<ActorCell>>,
  cell: Box<ActorCell>,
  waiting_run: Option<MailboxRun<ActorCell>>,
}

struct Scene {
  executor: Arc<Executor>,
  boundary: Arc<ChannelBoundary>,
  internal_pool: HeldPool,
  outcomes: Outcomes,
  enqueued_order: BTreeMap<&'static str, VecDeque<i64>>,
  sent: BTreeMap<i64, bool>,
  holding: BTreeMap<i64, HeldDelivery>,
  last_action: String,
}

fn recipient_of(envelope: i64) -> &'static str {
  if envelope == 3 {
    "/"
  } else {
    "/system"
  }
}

impl Scene {
  fn new() -> Self {
    let (pool, internal_pool) = (HeldPool::default(), HeldPool::default());
    let boundary = Arc::new(ChannelBoundary::new());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(1))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(internal_pool.clone()), Throughput::new(1));
    let executor = executor_under(None, "PooledBoundaryMbt", &boundary, dispatchers, Arc::new(StdLockFactory));

    let outcomes: Outcomes = Arc::default();
    let seen = Arc::clone(&outcomes);
    let listener = next_actor_ref(
      executor.root.with_child("outcomes"),
      Arc::new(FunctionBoundary::new(Arc::new(move |_: &ActorRef, event: Message| {
        let dead = event.downcast_ref::<DeadLetter>().map(|letter| (letter.message().clone(), "dead"));
        let unhandled = event.downcast_ref::<UnhandledMessage>().map(|found| (found.message().clone(), "delivered"));
        let Some((message, outcome)) = dead.or(unhandled) else {
          return;
        };
        if let Some(Number(n)) = message.downcast_ref::<Number>() {
          seen.lock().unwrap().entry(*n).or_default().push(outcome);
        }
      }))),
    );
    let weak = WeakActorSystem::new(
      "PooledBoundaryMbt".to_owned(),
      Arc::downgrade(&executor),
      Arc::downgrade(&executor.boundary),
      executor.dead_letters_weak(),
      executor.scheduler_weak(),
      executor.default_task_executor_weak(),
    );
    let stream = EventStream::new(weak, false);
    stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    stream.subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
    executor.set_dead_letter_bus(stream.downgrade());
    executor.set_event_stream(stream);

    // Finish startup `Create` + `Watch` on all three guardians.
    while internal_pool.run_next() || pool.run_next() {}

    Self {
      executor,
      boundary,
      internal_pool,
      outcomes,
      enqueued_order: BTreeMap::from([("/system", VecDeque::new()), ("/", VecDeque::new())]),
      sent: BTreeMap::new(),
      holding: BTreeMap::new(),
      last_action: "init".to_owned(),
    }
  }

  fn guardian_ref(&self, name: &str) -> &ActorRef {
    match name {
      | "/system" => &self.executor.system_guardian,
      | "/" => &self.executor.root_guardian,
      | other => panic!("unknown guardian {other}"),
    }
  }

  fn guardian_mailbox(&self, name: &str) -> Arc<Mailbox<ActorCell>> {
    Arc::clone(self.guardian_ref(name).mailbox_endpoint().expect("guardian has mailbox"))
  }

  fn enqueue(&mut self, envelope: i64) {
    let guardian_name = recipient_of(envelope);
    let target = self.guardian_ref(guardian_name).clone();
    let was_closed = target.mailbox_is_closed();
    target.tell(Number(envelope), self.executor.dead_letters.as_ref().clone());
    assert!(!self.boundary.has_pending(), "guardian send must not strand on shard boundary");
    self.sent.insert(envelope, true);
    if !was_closed {
      self.enqueued_order.get_mut(guardian_name).unwrap().push_back(envelope);
    }
    self.last_action = "enqueue".to_owned();
  }

  fn start_run(&mut self, thread: i64, guardian_name: &str) {
    let guardian_static: &'static str = if guardian_name == "/" { "/" } else { "/system" };
    let mailbox = self.guardian_mailbox(guardian_static);
    // Drain any queued ticket representing this mailbox's pool scheduling.
    let _ = self.internal_pool.take_ticket();
    match mailbox.acquire_cell_for_run() {
      | AcquireCell::Acquired(cell) => {
        let waiting_run = Mailbox::take_waiting_run(&mailbox);
        let envelope_id = self
          .enqueued_order
          .get_mut(guardian_static)
          .unwrap()
          .pop_front()
          .expect("guardian mailbox has queued envelope");
        self.holding.insert(thread, HeldDelivery { envelope_id, mailbox, cell, waiting_run });
      },
      | AcquireCell::Occupied => {
        // Real mailbox mutual exclusion rejects a second concurrent thread on
        // the same guardian (hit by `bugNoExclusivityDeliversTwoAtOnceTest`).
      },
      | AcquireCell::Closed => {},
    }
    self.last_action = "startRun".to_owned();
  }

  fn finish_run(&mut self, thread: i64) {
    if let Some(mut held) = self.holding.remove(&thread) {
      let mut env: &SharedTables = &self.executor;
      let _delivered = held.mailbox.process_mailbox(&mut held.cell, &mut env, Some(Throughput::new(1)));
      drop(held.mailbox.release_cell(held.cell));
      drop(held.waiting_run);
      held.mailbox.set_as_idle();
      if let Some(run) = Mailbox::try_schedule(&held.mailbox) {
        let _ = held.mailbox.hand_over(ManualTask::Run(run));
      }
    }
    self.last_action = "finishRun".to_owned();
  }

  fn close_mailbox(&mut self, guardian_name: &str) {
    let guardian_static: &'static str = if guardian_name == "/" { "/" } else { "/system" };
    let target = self.guardian_ref(guardian_static).clone();
    let mailbox = self.guardian_mailbox(guardian_static);
    let drain = mailbox.close();
    self.executor.publish_envelopes_to_dead_letters(drain.messages, &target);
    drop(drain.cell);
    drop(drain.system);
    self.enqueued_order.get_mut(guardian_static).unwrap().clear();
    self.last_action = "closeMailbox".to_owned();
  }

  fn observe(&self) -> ModelState {
    let outcomes = self.outcomes.lock().unwrap();
    let mut at = BTreeMap::new();
    for e in 1..=3 {
      let place = if let Some(events) = outcomes.get(&e) {
        assert_eq!(events.len(), 1, "envelope {e} observed more than once: {events:?}");
        events[0]
      } else if self.holding.values().any(|h| h.envelope_id == e) {
        "delivering"
      } else if self.sent.contains_key(&e) {
        if self.boundary.has_pending() {
          "boundary"
        } else {
          "queued"
        }
      } else {
        "unsent"
      };
      at.insert(e, place.to_owned());
    }
    let holding = (1..=2).map(|t| (t, self.holding.get(&t).map_or(0, |h| h.envelope_id))).collect();
    ModelState {
      at,
      holding,
      sys_closed: self.executor.system_guardian.mailbox_is_closed(),
      root_closed: self.executor.root_guardian.mailbox_is_closed(),
      last_action: self.last_action.clone(),
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    // Release any held cells back to their mailboxes before executor drop.
    let held: Vec<HeldDelivery> = mem::take(&mut self.holding).into_values().collect();
    for h in held {
      drop(h.mailbox.release_cell(h.cell));
      h.mailbox.set_as_idle();
    }
  }
}

#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Option<(String, String)>>>);

#[derive(Debug)]
struct Compared {
  model: Option<ModelState>,
  trail: Option<Trail>,
  action: Option<String>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|model| Self { model: Some(model), trail: None, action: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(m), Some(r), Some(trail)) = (&model.model, &real.model, &real.trail) {
      let diff = m.diff(r);
      if !diff.is_empty() {
        let mut slot = trail.0.borrow_mut();
        if slot.is_none() {
          *slot = Some((real.action.clone().unwrap_or_default(), diff));
        }
      }
    }
    true
  }
}

struct Replay {
  scene: Option<Scene>,
  trail: Trail,
  last_action: String,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} missing `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("decode nondet pick")
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.last_action = step.action_taken().to_owned();
    match step.action_taken() {
      | "Init" => self.scene = Some(Scene::new()),
      | "Enqueue" => {
        let e = pick::<i64>(step, "envelope");
        self.scene.as_mut().unwrap().enqueue(e);
      },
      | "StartRun" => {
        let t = pick::<i64>(step, "thread");
        let g = pick::<String>(step, "guardian");
        self.scene.as_mut().unwrap().start_run(t, &g);
      },
      | "FinishRun" => {
        let t = pick::<i64>(step, "thread");
        self.scene.as_mut().unwrap().finish_run(t);
      },
      | "CloseMailbox" => {
        let g = pick::<String>(step, "guardian");
        self.scene.as_mut().unwrap().close_mailbox(&g);
      },
      | "Idle" => {},
      | other => panic!("unexpected pooled_boundary_delivery action: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    Ok(Self {
      model: replay.scene.as_ref().map(Scene::observe),
      trail: Some(replay.trail.clone()),
      action: Some(replay.last_action.clone()),
    })
  }
}

fn replay_named(run: &str) -> Option<(String, String)> {
  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone(), last_action: String::new() };
  let config = Config {
    test_name: format!("pooled_boundary_delivery::{run}"),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: Some("pooled_boundary_delivery".to_owned()),
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("pooled_boundary_delivery::{run} failed: {err:#}"));
  let diff = trail.0.borrow().clone();
  diff
}

#[test]
#[ignore = "quint-connect MBT"]
fn pooled_boundary_delivery_matches_quint_spec() {
  for run in [
    "fixedIdlePoolDeliversInOrderTest",
    "fixedOtherGuardianIsDeliveredMeanwhileTest",
    "fixedCloseDrainsAndRoutesLateSendsToDeadLettersTest",
  ] {
    assert_eq!(replay_named(run), None, "{run} diverged from real system");
  }

  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone(), last_action: String::new() };
  let config = Config {
    test_name: "pooled_boundary_delivery::walks".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("pooled_boundary_delivery".to_owned()),
      init: None,
      step: None,
      max_samples: Some(64),
      max_steps: Some(14),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("pooled_boundary_delivery walks failed: {err:#}"));
  assert_eq!(trail.0.borrow().clone(), None, "random walks diverged");
}

#[test]
#[ignore = "quint-connect MBT"]
fn pooled_boundary_delivery_rejects_mutants() {
  for (run, expected_action, expected_fragment) in [
    ("bugLeaveAtBoundaryStrandsEnvelopeTest", "Enqueue", "1: \"queued\""),
    ("bugNoExclusivityDeliversTwoAtOnceTest", "StartRun", "2: 0"),
    ("bugDropAtCloseLosesEnvelopeTest", "CloseMailbox", "1: \"dead\""),
    ("bugDropAfterCloseLosesEnvelopeTest", "Enqueue", "1: \"dead\""),
  ] {
    let (action, diff) = replay_named(run).unwrap_or_else(|| panic!("{run} must diverge from real system"));
    assert_eq!(action, expected_action, "{run} diverged at {action}: {diff}");
    assert!(diff.contains(expected_fragment), "{run} diff did not contain `{expected_fragment}`: {diff}");
  }
}
