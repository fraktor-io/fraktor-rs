// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay the last reservation of a pooled system. The signal samples ownership
//! inside notification, while the ticket that released the reservation is still running.

use super::pooled_ticket_test::{pooled_executor_with_clock, HeldPool};
use super::*;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::pool::ExecutorLink;
use crate::kernel::tests::{assert_all_rejected, named_mbt_config, rejected_as_named};
use fraktor_actor_port::WakeSignal;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result as MbtResult, State, Step};
use serde::Deserialize;
use std::io;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/final_wake_boundary.qnt";
const RUNS: [(&str, Retain); 4] = [
  ("mailboxTest", Retain::MailboxLink),
  ("terminationTest", Retain::Task),
  ("dispatcherDrainTest", Retain::Drain),
  ("tickDrainTest", Retain::Drain),
];

#[derive(Clone, Copy, Eq, PartialEq)]
enum Retain {
  Nothing,
  MailboxLink,
  Task,
  Drain,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Wake {
  owners: usize,
  link_alive: bool,
  in_drain: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  live: usize,
  link_alive: bool,
  drain_queued: bool,
  complete: bool,
  at_wake: Wake,
}

#[derive(Clone)]
struct Probe {
  executor: Weak<Executor>,
  link: Weak<ExecutorLink<ActorCell>>,
  in_drain: Arc<AtomicBool>,
  sample: Arc<Mutex<Wake>>,
}

impl Probe {
  fn register(&self) {
    let caller = self.executor.upgrade().expect("the caller holds the system");
    caller.reservations().register(&(Arc::new(self.clone()) as Arc<dyn WakeSignal>));
  }
}

impl WakeSignal for Probe {
  fn notify(&self) {
    let caller = self.executor.upgrade().expect("the caller holds the system");
    if caller.reservations().live() != 0 {
      self.register();
      return;
    }
    drop(caller);
    *self.sample.lock().unwrap() = Wake {
      owners: self.executor.strong_count(),
      link_alive: self.link.strong_count() != 0,
      in_drain: self.in_drain.load(Ordering::SeqCst),
    };
  }

  fn wait(&self, _: Duration) -> bool {
    panic!("the held pool runs synchronously")
  }
}

struct Close(Weak<Executor>);

impl Actor for Close {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.upgrade().expect("the mailbox is running").force_release();
    Ok(())
  }
}

struct Replay {
  executor: Arc<Executor>,
  clock: Arc<ControlledClock>,
  pool: HeldPool,
  probe: Probe,
  retain: Retain,
}

impl Replay {
  fn new(retain: Retain) -> Self {
    let pool = HeldPool::default();
    let clock = Arc::new(ControlledClock(Mutex::new(Duration::ZERO)));
    let executor = pooled_executor_with_clock(
      "FinalWake",
      &Arc::new(ChannelBoundary::new()),
      &pool,
      Arc::new(StdLockFactory),
      clock.clone(),
    );
    let probe = Probe {
      executor: Arc::downgrade(&executor),
      link: Weak::new(),
      in_drain: Arc::default(),
      sample: Arc::default(),
    };
    Self { executor, clock, pool, probe, retain }
  }

  fn queue_close(&mut self) {
    let system = Arc::downgrade(&self.executor);
    let actor = self.executor.try_spawn_user(Props::new(move || Close(system.clone())), None).unwrap();
    while self.pool.run_next() {}
    actor.tell("close", actor.no_sender());
    let mailbox = self.executor.mailbox_of(&actor).expect("the actor has a mailbox");
    self.probe.link = Arc::downgrade(&mailbox.link().expect("the scheduled mailbox owns its link"));
    self.probe.register();
  }

  fn queue_termination(&self) {
    let probe = self.probe.clone();
    Executor::register_on_termination(&self.executor, move || probe.register()).unwrap();
    self.executor.begin_termination();
    while !self.executor.bubble_walker.has_ended() {
      assert!(self.pool.run_next(), "the guardians must hand off to the termination task");
    }
    assert_eq!(self.pool.held(), 1, "only the termination task is left");
  }

  fn queue_drain(&self, tick: bool) {
    let pool = self.pool.clone();
    let probe = self.probe.clone();
    let retain = self.retain == Retain::Drain;
    let continuation = Box::new(move || {
      let owner = retain.then(|| probe.executor.upgrade().unwrap());
      probe.in_drain.store(true, Ordering::SeqCst);
      assert!(pool.run_next(), "the continuation runs the termination task");
      probe.in_drain.store(false, Ordering::SeqCst);
      drop(owner);
    });
    if tick {
      self.executor.internal_task_executor.execute_later(continuation);
      assert!(self.pool.take_ticket(), "discard the dispatcher ticket so only the tick can drain");
      *self.clock.0.lock().unwrap() = self.executor.scheduler_tick_duration() * 2;
      self.executor.fire_due_tasks();
    } else {
      assert!(self.executor.internal_task_executor.try_execute_async(continuation), "the dispatcher takes the drain");
    }
    let drain = self.pool.tasks.lock().unwrap().pop_front().expect("a drain ticket");
    self.queue_termination();
    self.pool.tasks.lock().unwrap().push_front(drain);
  }

  fn wake(&self) {
    let link = (self.retain == Retain::MailboxLink).then(|| self.probe.link.upgrade().unwrap());
    let task_owner = (self.retain == Retain::Task).then(|| Arc::clone(&self.executor));
    assert!(self.pool.run_next(), "the last ticket must run");
    drop((link, task_owner));
  }
}

impl ReplayDriver for Replay {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    match step.action_taken() {
      | "Init" => while self.pool.run_next() {},
      | "CloseMailbox" => self.queue_close(),
      | "Terminate" => self.queue_termination(),
      | "DispatchDrain" => self.queue_drain(false),
      | "TickDrain" => self.queue_drain(true),
      | "WakeCaller" => self.wake(),
      | other => return Err(io::Error::other(format!("unknown final wake step {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Seen> {
    Ok(Seen {
      live: self.executor.reservations().live(),
      link_alive: self.probe.link.strong_count() != 0,
      drain_queued: self.executor.has_internal_tasks(),
      complete: self.executor.termination_future().is_completed(),
      at_wake: *self.probe.sample.lock().unwrap(),
    })
  }
}

impl Driver for Replay {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Seen {
  fn from_driver(driver: &Replay) -> MbtResult<Self> {
    driver.observe_state()
  }
}

fn replay<D>(run: &str, driver: D) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let mut config = named_mbt_config(SPEC, run, "0x3601");
  config.gen_config.main = Some("final_wake_boundary".into());
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn final_wake_matches_quint_spec() {
  for (run, _) in RUNS {
    if let Err(error) = replay(run, Replay::new(Retain::Nothing)) {
      panic!("{run}: {error:#}");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn final_wake_rejects_retained_owners() {
  assert_all_rejected(RUNS.map(|(run, retain)| {
    let differs: fn(&Seen, &Seen) -> bool = match retain {
      | Retain::MailboxLink => |model, real| late_owner(model, real, true, false),
      | Retain::Task => |model, real| late_owner(model, real, false, false),
      | Retain::Drain => |model, real| late_owner(model, real, false, true),
      | Retain::Nothing => panic!("RUNS only contains retained-owner mutants"),
    };
    rejected_as_named(run, Replay::new(retain), Some("WakeCaller"), differs, |driver| replay(run, driver))
  }));
}

fn late_owner(model: &Seen, real: &Seen, link_alive: bool, in_drain: bool) -> bool {
  let late = Wake { owners: 2, link_alive, in_drain };
  model.at_wake == Wake { owners: 1, link_alive: false, in_drain } && *real == Seen { at_wake: late, ..*model }
}
