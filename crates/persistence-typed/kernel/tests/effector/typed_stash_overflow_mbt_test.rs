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

//! A command arrives while the previous command waits for recovery.

use std::{
  any::type_name,
  num::NonZeroU64,
  sync::{Arc, Mutex},
  thread,
  time::Instant,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error as ErrorEvent, LogEvent, Warning},
    Dropped,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behaviors, Signal, SupervisorStrategy},
  stash::StashOverflowError,
};
use fraktor_persistence_kernel::{journal::JournalSettings, snapshot::SnapshotStoreSettings};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;
use fraktor_persistence_typed_kernel::{signal::EffectorSignal, EventSourcedEffector};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{config, persistence_setup, run_until_idle, Answer, HeldJournal, State as Aggregate},
  four_phase_host::{Host, PATIENCE},
  four_phase_pekko_spec::{base_config, build_kit, simple_behavior, Cmd, MemJournal, MemSnapshotStore, OpReply},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver},
};

#[derive(Debug, PartialEq)]
struct Order(u32);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
enum Policy {
  Drop,
  Stop,
  Resume,
  Restart,
}

#[derive(Default)]
struct Reports {
  warnings: Vec<String>,
  drops: Vec<String>,
  handled: Vec<Order>,
  failures: usize,
  stops: usize,
  restarts: usize,
  recoveries: usize,
}

struct World {
  policy: Policy,
  host: Host,
  journal: HeldJournal,
  actor: ActorRef<Order>,
  reports: Arc<Mutex<Reports>>,
}

impl World {
  fn new(threads: bool, policy: Policy, capacity: u32) -> Self {
    let journal = HeldJournal::default();
    let setup = persistence_setup(&journal).with_max_concurrent_recoveries(1);
    let host = if threads { Host::threads(setup) } else { Host::driven(setup) };
    let reports = Arc::new(Mutex::new(Reports::default()));
    Self::listen(&host, reports.clone());
    let seen = reports.clone();
    let settings = config().with_stash_capacity(NonZeroU64::new(u64::from(capacity)).expect("positive"));
    let settings = if policy == Policy::Drop {
      settings
    } else {
      settings.with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail)
    };
    let signals = reports.clone();
    let settings = settings.with_signal_handler(move |_, signal| {
      let mut log = signals.lock().expect("reports");
      match signal {
        | EffectorSignal::Actor(Signal::PostStop) => log.stops += 1,
        | EffectorSignal::Actor(Signal::PreRestart) => log.restarts += 1,
        | _ => return Ok(false),
      }
      Ok(true)
    });
    let behavior = EventSourcedEffector::behavior(settings, move |_, _: &Aggregate, _| {
      seen.lock().expect("reports").recoveries += 1;
      let seen = seen.clone();
      Ok(Behaviors::receive_message(move |order| {
        seen.lock().expect("reports").handled.push(order);
        Behaviors::same()
      }))
    });
    let strategy = match policy {
      | Policy::Drop | Policy::Stop => SupervisorStrategy::stop(),
      | Policy::Resume => SupervisorStrategy::resume(),
      | Policy::Restart => SupervisorStrategy::restart().into(),
    };
    let behavior = Behaviors::supervise(behavior).on_failure::<StashOverflowError>(strategy);
    let actor = host.spawn(behavior, "orders");
    host.settle();
    Self { policy, host, journal, actor, reports }
  }

  fn listen(host: &Host, log: Arc<Mutex<Reports>>) {
    let system = host.system().classic();
    let listener = system.downgrade().function_ref("stash-events", move |_: Option<&ClassicActorRef>, msg: Message| {
      let mut log = log.lock().expect("reports");
      if let Some(warning) = msg.downcast_ref::<Warning>() {
        let text = warning.message().unwrap_or_default();
        if text.starts_with("Stash buffer") {
          log.warnings.push(text.to_owned());
        }
      }
      if msg.downcast_ref::<ErrorEvent>().is_some_and(ErrorEvent::is_cause::<StashOverflowError>) {
        log.failures += 1;
      }
      if let Some(drop) = msg.downcast_ref::<Dropped>() {
        log.drops.push(drop.reason().to_owned());
      }
    });
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<Warning>());
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<ErrorEvent>());
    system.event_stream().subscribe(Some(listener), EventClass::of::<Dropped>());
  }

  fn send(&self, id: u32) {
    self.actor.tell(Order(id));
    self.host.settle();
  }
}

#[test]
fn default_drop_names_the_rejected_command_and_preserves_the_first() {
  for capacity in 1..=3 {
    let world = World::new(false, Policy::Drop, capacity);
    for id in 1..=capacity + 2 {
      world.send(id);
    }
    world.journal.answer(Answer::Accept);
    world.host.settle();
    let reports = world.reports.lock().expect("reports");
    assert_eq!(reports.handled, (1..=capacity).map(Order).collect::<Vec<_>>());
    assert_eq!(reports.drops, ["Stash buffer is full"; 2]);
    assert_eq!(reports.warnings, vec![format!("Stash buffer is full, dropping message [{}]", type_name::<Order>()); 2]);
  }
}

#[test]
fn fail_returns_the_only_permit_without_dropping() {
  for capacity in 1..=3 {
    let world = World::new(false, Policy::Stop, capacity);
    assert!(world.journal.is_waiting());
    let next = EventSourcedEffector::behavior(config(), |_, _: &Aggregate, _| Ok(Behaviors::empty::<()>()));
    let queued = world.host.spawn(next, "queued");
    for id in 1..=capacity {
      world.send(id);
      assert!(!world.host.is_terminated(&world.actor));
    }
    world.send(capacity + 1);
    assert!(world.host.is_terminated(&world.actor));
    world.journal.answer(Answer::Accept);
    world.host.settle();
    assert!(world.journal.is_waiting(), "queued actor obtained the permit");
    world.journal.answer(Answer::Accept);
    world.host.settle();
    assert!(!world.host.is_terminated(&queued));
    let reports = world.reports.lock().expect("reports");
    assert_eq!((reports.failures, reports.stops, reports.restarts), (1, 1, 0));
    assert!(reports.handled.is_empty());
    assert!(reports.warnings.is_empty());
    assert!(reports.drops.is_empty());
  }
}

const SPEC: &str = "specs/interface/typed_stash_overflow_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Status {
  tag: String,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  status: Status,
  failures: usize,
  completed: bool,
  warnings_with_type_name: usize,
  dropped_published: usize,
  delivered: usize,
}

impl World {
  fn observe(&self) -> Observed {
    let terminated = self.host.is_terminated(&self.actor);
    let reports = self.reports.lock().expect("reports");
    let status = match (terminated, reports.stops, reports.restarts) {
      | (true, 1, 0) => "Failed",
      | (false, 0, 0) => "Running",
      | (false, 0, 1) => "Restarted",
      | other => panic!("unexpected termination, PostStop and PreRestart counts: {other:?}"),
    };
    let warning = format!("Stash buffer is full, dropping message [{}]", type_name::<Order>());
    assert!(reports.drops.iter().all(|reason| reason == "Stash buffer is full"));
    assert!([Order(1)].starts_with(&reports.handled));
    Observed {
      status: Status { tag: status.into() },
      failures: reports.failures,
      completed: reports.recoveries == 1,
      warnings_with_type_name: reports.warnings.iter().filter(|text| **text == warning).count(),
      dropped_published: reports.drops.len(),
      delivered: reports.handled.len(),
    }
  }

  fn overflow_observed(&self) -> bool {
    match self.policy {
      | Policy::Drop => !self.reports.lock().expect("reports").drops.is_empty(),
      | Policy::Resume => self.reports.lock().expect("reports").failures > 0,
      | Policy::Restart => self.reports.lock().expect("reports").restarts > 0,
      | Policy::Stop => self.host.is_terminated(&self.actor),
    }
  }

  fn complete_recovery(&self) {
    if self.policy == Policy::Restart {
      // The old incarnation's pending read completes before the new one.
      self.journal.answer(Answer::Accept);
      self.settle_when(|w| w.journal.is_waiting());
    }
    self.journal.answer(Answer::Accept);
    self.settle_when(|w| {
      let reports = w.reports.lock().expect("reports");
      reports.recoveries > 0 && (w.policy == Policy::Restart || !reports.handled.is_empty())
    });
  }

  fn settle_when(&self, done: impl Fn(&Self) -> bool) {
    self.host.settle();
    if matches!(self.host, Host::Threads(_)) {
      let deadline = Instant::now() + dilated(PATIENCE);
      while !done(self) && Instant::now() < deadline {
        thread::yield_now();
      }
    }
  }
}

#[derive(Default)]
struct Overflow<const THREADS: bool> {
  world: Option<World>,
  sent: u32,
}

impl<const THREADS: bool> ItfReplayDriver for Overflow<THREADS> {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      let world = World::new(THREADS, pick(step, "policy"), 1);
      world.settle_when(|w| w.journal.is_waiting());
      assert!(world.journal.is_waiting(), "recovery must hold the permit");
      self.world = Some(world);
      return Ok(());
    }
    let world = self.world.as_ref().expect("initialized");
    match step.action_taken() {
      | "StashCommand" => {
        self.sent += 1;
        world.send(self.sent);
        if self.sent == 2 {
          world.settle_when(World::overflow_observed);
        }
      },
      | "CompleteRecovery" => world.complete_recovery(),
      | "Rest" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Observed> {
    Ok(self.world.as_ref().expect("initialized").observe())
  }
}

impl<const THREADS: bool> Driver for Overflow<THREADS> {
  type State = Observed;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl<const THREADS: bool> ReplayDriver for Overflow<THREADS> {}

impl<const THREADS: bool> State<Overflow<THREADS>> for Observed {
  fn from_driver(driver: &Overflow<THREADS>) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the trace cache"]
fn replays_both_strategies() {
  let runs = [("dropTest", 4), ("failTest", 3), ("resumeTest", 4), ("restartTest", 4)];
  replay_mbt(SPEC, &runs, Overflow::<false>::default);
  replay_mbt(SPEC, &runs, Overflow::<true>::default);
}

#[test]
#[ignore = "requires Quint or the trace cache"]
fn rejects_silent_loss_and_ignored_failure() {
  let mutants = [
    Mutant {
      name: "BugSilentLoss",
      run: "dropTest",
      edits: &[(
        "warningsWithTypeName: o.warningsWithTypeName + 1, droppedPublished: o.droppedPublished + 1",
        "warningsWithTypeName: 0, droppedPublished: 0",
      )],
      violates: ("dropReportsEveryOverflow", "stashCommand"),
      diverges: "dropTest step 2 StashCommand.droppedPublished: expected 0, got 1",
    },
    Mutant {
      name: "BugMissingType",
      run: "dropTest",
      edits: &[("warningsWithTypeName: o.warningsWithTypeName + 1", "warningsWithTypeName: 0")],
      violates: ("dropReportsEveryOverflow", "stashCommand"),
      diverges: "dropTest step 2 StashCommand.warningsWithTypeName: expected 0, got 1",
    },
    Mutant {
      name: "BugIgnoredFail",
      run: "failTest",
      edits: &[("Stop => { ...s, stashed: 0, observed: { ...o, status: Failed } }", "Stop => { ...s, observed: o }")],
      violates: ("failStopsOnOverflow", "stashCommand"),
      diverges: r#"failTest step 2 StashCommand.status: expected {"tag":"Running"}, got {"tag":"Failed"}"#,
    },
    Mutant {
      name: "BugPrematureTeardown",
      run: "resumeTest",
      edits: &[("Resume => { ...s, observed: o }", "Resume => { ...s, stashed: 0, observed: o }")],
      violates: ("resumeKeepsStash", "stashCommand"),
      diverges: "resumeTest step 3 CompleteRecovery.delivered: expected 0, got 1",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Overflow::<false>::default);
}

#[test]
fn overflowing_a_waiter_or_a_snapshot_load_preserves_the_permit_limit() {
  let journal = MemJournal::default();
  let snapshots = MemSnapshotStore::default();
  snapshots.load_gate.set_hold(true);
  let kit =
    build_kit("StashLimit", &journal, &snapshots, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  let start = |id| {
    let settings = base_config(id)
      .with_stash_capacity(NonZeroU64::MIN)
      .with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail);
    let actor = kit.spawn(simple_behavior(settings, Arc::default()));
    run_until_idle(&kit);
    actor
  };
  let holder = start("holder");
  let waiter = start("waiter");
  let next = start("next");
  for (actor, pending) in [(waiter, 1), (holder, 2)] {
    actor.tell(Cmd::Add(1));
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
    assert_eq!(snapshots.load_gate.pending(), pending);
  }
  snapshots.load_gate.release(OpReply::Ok);
  snapshots.load_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  let state = Arc::new(Mutex::new(Vec::new()));
  next.tell(Cmd::Add(3));
  next.tell(Cmd::Read(state.clone()));
  run_until_idle(&kit);
  assert_eq!(*state.lock().expect("state"), [3]);
}

#[test]
fn overflow_fails_while_persisting_or_saving_a_snapshot() {
  for snapshot in [false, true] {
    let journal = MemJournal::default();
    let snapshots = MemSnapshotStore::default();
    let gate = if snapshot { &snapshots.save_gate } else { &journal.write_gate };
    gate.set_hold(true);
    let kit =
      build_kit("BusyStash", &journal, &snapshots, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
    let settings = base_config("busy")
      .with_snapshot_when(move |_, _, _| snapshot)
      .with_stash_capacity(NonZeroU64::MIN)
      .with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail);
    let actor = kit.spawn(simple_behavior(settings, Arc::default()));
    run_until_idle(&kit);
    actor.tell(Cmd::Add(1));
    run_until_idle(&kit);
    assert_eq!(gate.pending(), 1);
    actor.tell(Cmd::Add(2));
    actor.tell(Cmd::Add(3));
    run_until_idle(&kit);
    assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
    gate.release(OpReply::Ok);
    run_until_idle(&kit);
  }
}

#[test]
fn resume_preserves_the_in_flight_continuation_and_stashed_commands() {
  for snapshot in [false, true] {
    let journal = MemJournal::default();
    let snapshots = MemSnapshotStore::default();
    let gate = if snapshot { &snapshots.save_gate } else { &journal.write_gate };
    gate.set_hold(true);
    let kit =
      build_kit("ResumeBusy", &journal, &snapshots, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
    let settings = base_config("busy")
      .with_snapshot_when(move |_, _, _| snapshot)
      .with_stash_capacity(NonZeroU64::MIN)
      .with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail);
    let log = Arc::default();
    let behavior = simple_behavior(settings, Arc::clone(&log));
    let actor =
      kit.spawn(Behaviors::supervise(behavior).on_failure::<StashOverflowError>(SupervisorStrategy::resume()));
    run_until_idle(&kit);
    actor.tell(Cmd::Add(1));
    run_until_idle(&kit);
    assert_eq!(gate.pending(), 1);
    let read = Arc::new(Mutex::new(Vec::new()));
    actor.tell(Cmd::Read(read.clone()));
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    gate.set_hold(false);
    gate.release(OpReply::Ok);
    run_until_idle(&kit);
    assert_eq!(*log.lock().expect("callbacks"), ["recovered:[]", "persisted:1"]);
    assert_eq!(*read.lock().expect("stashed read"), [1]);
    actor.tell(Cmd::Add(3));
    actor.tell(Cmd::Read(read.clone()));
    run_until_idle(&kit);
    assert_eq!(*read.lock().expect("later read"), [1, 3]);
  }
}

#[test]
fn resume_keeps_recovery_and_its_permit_until_replay_finishes() {
  let world = World::new(false, Policy::Resume, 1);
  let next = EventSourcedEffector::behavior(config(), |_, _: &Aggregate, _| Ok(Behaviors::empty::<()>()));
  let queued = world.host.spawn(next, "waiting");
  world.send(1);
  world.send(2);
  assert!(!world.host.is_terminated(&world.actor));
  world.journal.answer(Answer::Accept);
  assert!(!world.journal.is_waiting(), "queued actor must still be waiting for the permit");
  world.host.settle();
  assert!(world.journal.is_waiting(), "the completed recovery returns its permit");
  world.journal.answer(Answer::Accept);
  world.host.settle();
  assert!(!world.host.is_terminated(&queued));
  world.send(3);
  let reports = world.reports.lock().expect("reports");
  assert_eq!((reports.failures, reports.stops, reports.restarts), (1, 0, 0));
  assert_eq!(reports.handled, [Order(1), Order(3)]);
}

#[test]
fn restart_returns_the_permit_and_discards_the_old_replay_and_stash() {
  let world = World::new(false, Policy::Restart, 1);
  world.send(1);
  world.send(2);
  world.journal.answer(Answer::Accept);
  world.host.settle();
  assert_eq!(world.reports.lock().expect("reports").recoveries, 0, "stale replay");
  assert!(world.journal.is_waiting(), "new incarnation recovered with the only permit");
  world.journal.answer(Answer::Accept);
  world.host.settle();
  world.send(3);
  let reports = world.reports.lock().expect("reports");
  assert_eq!((reports.failures, reports.stops, reports.restarts), (1, 0, 1));
  assert_eq!(reports.recoveries, 1);
  assert_eq!(reports.handled, [Order(3)]);
}

#[test]
fn resume_preserves_the_snapshot_load_and_the_next_permit_request() {
  let journal = MemJournal::default();
  let snapshots = MemSnapshotStore::default();
  snapshots.load_gate.set_hold(true);
  let kit =
    build_kit("ResumeLimit", &journal, &snapshots, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  let start = |id| {
    let log = Arc::default();
    let settings = base_config(id)
      .with_stash_capacity(NonZeroU64::MIN)
      .with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail);
    let behavior = simple_behavior(settings, Arc::clone(&log));
    let actor =
      kit.spawn(Behaviors::supervise(behavior).on_failure::<StashOverflowError>(SupervisorStrategy::resume()));
    run_until_idle(&kit);
    (actor, log)
  };
  let (holder, first) = start("holder");
  let (waiter, second) = start("waiter");
  for actor in [holder, waiter] {
    actor.tell(Cmd::Add(1));
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    assert_eq!(snapshots.load_gate.pending(), 1);
  }
  for log in [first, second] {
    snapshots.load_gate.release(OpReply::Ok);
    run_until_idle(&kit);
    assert_eq!(*log.lock().expect("callbacks"), ["recovered:[]", "persisted:1"]);
  }
  assert_eq!(snapshots.load_gate.pending(), 0);
}
