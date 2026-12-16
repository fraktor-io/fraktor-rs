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

//! Model-based tests that replay `specs/injected_scheduler_timers.qnt` traces
//! against a real [`ActorSystem`] with [`ManualScheduler`] installed through
//! [`SchedulerSetup`] (issue #575).
//!
//! Each step drives a real actor with receive timeouts, influencing and
//! non-influencing messages, independent system-clock advances, and
//! [`ManualScheduler::time_passes`]. The negative control replays a copy of
//! the spec in which advancing the system clock fires scheduled receive
//! timeouts without calling `time_passes` (the pre-#575 divergence).

use core::{result, time::Duration};
use std::io;
use std::sync::{
  atomic::{AtomicBool, AtomicI64, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, NotInfluenceReceiveTimeout, Props, ReceiveTimeout, ReceiveTimeoutSetting,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::manual_scheduler::ManualScheduler;
use crate::tests::{assert_rejected_as_named, pick, run_mbt, Mutant};

const SPEC: &str = "specs/injected_scheduler_timers.qnt";
const SEED: &str = "0x575";
const SAMPLES: usize = 60;
const STEPS: usize = 20;

#[derive(Default)]
struct ControlledClock(Mutex<Duration>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

#[derive(Clone, Copy)]
struct TransparentTick;
impl NotInfluenceReceiveTimeout for TransparentTick {}
#[derive(Clone, Copy)]
struct SetTimeoutCmd(ReceiveTimeoutSetting);
#[derive(Clone, Copy)]
struct RegularTick;
#[derive(Clone, Copy)]
struct StopSelf;

struct ObservedActorState {
  timeouts: AtomicI64,
  alive: AtomicBool,
  setting: AtomicI64,
}

struct MbtTimeoutActor(Arc<ObservedActorState>);

impl Actor for MbtTimeoutActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.0.timeouts.fetch_add(1, Ordering::SeqCst);
    } else if let Some(&SetTimeoutCmd(setting)) = message.downcast_ref::<SetTimeoutCmd>() {
      context.set_receive_timeout(setting);
      let recorded = match context.receive_timeout() {
        | ReceiveTimeoutSetting::Finite(duration) => duration.as_millis() as i64,
        | ReceiveTimeoutSetting::Undefined | ReceiveTimeoutSetting::Infinite => 0,
      };
      self.0.setting.store(recorded, Ordering::SeqCst);
    } else if message.is::<StopSelf>() {
      let me = context.self_ref();
      context.stop(&me);
    }
    Ok(())
  }

  fn post_stop(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.0.alive.store(false, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct InjectedSchedulerTimersState {
  setting: i64,
  alive: bool,
  timeouts: i64,
}

struct InjectedSchedulerTimersDriver {
  system: ActorSystem,
  manual: Arc<ManualScheduler>,
  clock: Arc<ControlledClock>,
  actor: ActorRef,
  observed: Arc<ObservedActorState>,
}

impl InjectedSchedulerTimersDriver {
  fn build() -> Self {
    let manual = Arc::new(ManualScheduler::new());
    let installed = Arc::clone(&manual);
    let setup =
      ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move || Arc::clone(&installed) as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("InjectedSchedulerTimersMbt", Arc::new(ChannelBoundary::new()), setup);
    let clock = Arc::new(ControlledClock::default());
    system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    system.register_not_influence_receive_timeout::<TransparentTick>();
    let observed = Arc::new(ObservedActorState {
      timeouts: AtomicI64::new(0),
      alive: AtomicBool::new(true),
      setting: AtomicI64::new(0),
    });
    let actor_state = Arc::clone(&observed);
    let actor = system.actor_of(Props::new(move || MbtTimeoutActor(Arc::clone(&actor_state))));
    system.run_until_idle();
    Self { system, manual, clock, actor, observed }
  }
}

impl Default for InjectedSchedulerTimersDriver {
  fn default() -> Self {
    Self::build()
  }
}

impl Drop for InjectedSchedulerTimersDriver {
  fn drop(&mut self) {
    self.system.terminate_and_run();
  }
}

impl State<InjectedSchedulerTimersDriver> for InjectedSchedulerTimersState {
  fn from_driver(driver: &InjectedSchedulerTimersDriver) -> Result<Self> {
    Ok(Self {
      setting: driver.observed.setting.load(Ordering::SeqCst),
      alive: driver.observed.alive.load(Ordering::SeqCst),
      timeouts: driver.observed.timeouts.load(Ordering::SeqCst),
    })
  }
}

impl Driver for InjectedSchedulerTimersDriver {
  type State = InjectedSchedulerTimersState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => *self = Self::build(),
      | "setTimeout" => {
        let delay = pick::<i64>(step, "d")?;
        let setting = if delay > 0 {
          ReceiveTimeoutSetting::Finite(Duration::from_millis(delay as u64))
        } else {
          ReceiveTimeoutSetting::Undefined
        };
        self.actor.tell(SetTimeoutCmd(setting), self.actor.no_sender());
        self.system.run_until_idle();
      },
      | "sendInfluencing" => {
        self.actor.tell(RegularTick, self.actor.no_sender());
        self.system.run_until_idle();
      },
      | "sendNonInfluencing" => {
        self.actor.tell(TransparentTick, self.actor.no_sender());
        self.system.run_until_idle();
      },
      | "advanceSystemClock" => {
        let delta = pick::<i64>(step, "delta")?;
        let mut now = self.clock.0.lock().unwrap();
        *now = now.saturating_add(Duration::from_millis(delta as u64));
        drop(now);
        self.system.run_until_idle();
      },
      | "timePasses" => {
        let delta = pick::<i64>(step, "delta")?;
        self.manual.time_passes(Duration::from_millis(delta as u64));
        self.system.run_until_idle();
      },
      | "stopActor" => {
        self.actor.tell(StopSelf, self.actor.no_sender());
        self.system.run_until_idle();
      },
      | other => return Err(io::Error::other(format!("unexpected injected scheduler action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn injected_scheduler_timers_matches_quint_spec() {
  run_mbt(
    "injected_scheduler_timers_matches_quint_spec",
    SPEC,
    SEED,
    SAMPLES,
    STEPS,
    InjectedSchedulerTimersDriver::default(),
  )
  .expect("receive timeouts under ManualScheduler follow the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_where_system_clock_fires_manual_receive_timeout() {
  let mutant = Mutant::new(
    "system_clock_fires_receive_timeout",
    SPEC,
    "pure def firesOnSystemClock(at: int, sn: int): bool = false",
    "pure def firesOnSystemClock(at: int, sn: int): bool = at >= 0 and sn >= at",
  );
  assert_rejected_as_named(
    "injected_scheduler_timers_system_clock_fires",
    InjectedSchedulerTimersDriver::default(),
    |model, rust| model.timeouts != rust.timeouts,
    |observed| run_mbt("injected_scheduler_timers_system_clock_fires", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
