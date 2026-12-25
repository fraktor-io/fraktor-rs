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

//! Replays `specs/interface/injected_scheduler_timers_contract.qnt` against a real `ActorSystem`
//! with `ManualScheduler` installed via `SchedulerSetup` (#575).

use core::{result, time::Duration};
use std::io;
use std::sync::{
  atomic::{AtomicBool, AtomicI64, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, RepeatControl, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::manual_scheduler::ManualScheduler;
use crate::tests::{assert_invariant_rejects, assert_rejects_mutants, pick, run_mbt, MbtMutant};

const SPEC: &str = "specs/interface/injected_scheduler_timers_contract.qnt";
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

struct CountingCancellable(Arc<dyn Cancellable>, Arc<AtomicI64>, Arc<AtomicBool>);
impl Cancellable for CountingCancellable {
  fn cancel(&self) -> bool {
    let cancelled = self.0.cancel();
    if cancelled && self.2.swap(false, Ordering::SeqCst) {
      self.1.fetch_sub(1, Ordering::SeqCst);
    }
    cancelled
  }
  fn is_cancelled(&self) -> bool {
    self.0.is_cancelled()
  }
}

struct CountingTask(Arc<dyn SchedulerTask>, Arc<AtomicI64>, Arc<AtomicBool>);
impl SchedulerTask for CountingTask {
  fn run(&self) {
    if self.2.swap(false, Ordering::SeqCst) {
      self.1.fetch_sub(1, Ordering::SeqCst);
    }
    self.0.run();
  }
  fn run_repeating(&self) -> RepeatControl {
    self.0.run_repeating()
  }
}

struct CountingScheduler(Arc<ManualScheduler>, Arc<AtomicI64>);
impl Scheduler for CountingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    let active = Arc::new(AtomicBool::new(true));
    self.1.fetch_add(1, Ordering::SeqCst);
    let wrapped = Arc::new(CountingTask(task, Arc::clone(&self.1), Arc::clone(&active)));
    match Scheduler::schedule_once(&*self.0, delay, wrapped, executor) {
      | Ok(inner) => Ok(Arc::new(CountingCancellable(inner, Arc::clone(&self.1), active))),
      | Err(e) => {
        if active.swap(false, Ordering::SeqCst) {
          self.1.fetch_sub(1, Ordering::SeqCst);
        }
        Err(e)
      },
    }
  }
  fn schedule_with_fixed_delay(
    &self,
    initial: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    Scheduler::schedule_with_fixed_delay(&*self.0, initial, delay, task, executor)
  }
  fn schedule_at_fixed_rate(
    &self,
    initial: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    Scheduler::schedule_at_fixed_rate(&*self.0, initial, interval, task, executor)
  }
  fn max_frequency(&self) -> f64 {
    Scheduler::max_frequency(&*self.0)
  }
}

#[derive(Clone, Copy)]
struct TransparentTick;
impl NotInfluenceReceiveTimeout for TransparentTick {}
#[derive(Clone, Copy)]
enum Cmd {
  Set(ReceiveTimeoutSetting),
  Tick,
  Stop,
}

struct Observed(AtomicI64, AtomicBool, AtomicI64);
struct MbtTimeoutActor(Arc<Observed>);
impl Actor for MbtTimeoutActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.0 .0.fetch_add(1, Ordering::SeqCst);
    } else if let Some(&Cmd::Set(setting)) = message.downcast_ref::<Cmd>() {
      context.set_receive_timeout(setting);
      let ms = match context.receive_timeout() {
        | ReceiveTimeoutSetting::Finite(d) => d.as_millis() as i64,
        | ReceiveTimeoutSetting::Undefined | ReceiveTimeoutSetting::Infinite => 0,
      };
      self.0 .2.store(ms, Ordering::SeqCst);
    } else if matches!(message.downcast_ref::<Cmd>(), Some(Cmd::Stop)) {
      let me = context.self_ref();
      context.stop(&me);
    }
    Ok(())
  }
  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.0 .1.store(false, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct InjectedSchedulerTimersState {
  setting: i64,
  alive: bool,
  timeouts: i64,
  live_tasks: i64,
}

struct InjectedSchedulerTimersDriver {
  system: ActorSystem,
  manual: Arc<ManualScheduler>,
  live_tasks: Arc<AtomicI64>,
  clock: Arc<ControlledClock>,
  actor: ActorRef,
  observed: Arc<Observed>,
}

impl InjectedSchedulerTimersDriver {
  fn build() -> Self {
    let (manual, live_tasks) = (Arc::new(ManualScheduler::new()), Arc::new(AtomicI64::new(0)));
    let counting = Arc::new(CountingScheduler(Arc::clone(&manual), Arc::clone(&live_tasks)));
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&counting) as Arc<dyn Scheduler>));
    let clock = Arc::new(ControlledClock::default());
    let mut system = ActorSystem::with_setup(
      "InjectedSchedulerTimersMbt",
      Arc::new(ChannelBoundary::new()),
      (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    system.register_not_influence_receive_timeout::<TransparentTick>();
    let observed = Arc::new(Observed(AtomicI64::new(0), AtomicBool::new(true), AtomicI64::new(0)));
    let state = Arc::clone(&observed);
    let actor = system.actor_of(Props::new(move || MbtTimeoutActor(Arc::clone(&state))));
    system.run_until_idle();
    Self { system, manual, live_tasks, clock, actor, observed }
  }

  fn tell<M: Send + Sync + 'static>(&mut self, msg: M) {
    self.actor.tell(msg, self.actor.no_sender());
    self.system.run_until_idle();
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
  fn from_driver(d: &InjectedSchedulerTimersDriver) -> Result<Self> {
    Ok(Self {
      setting: d.observed.2.load(Ordering::SeqCst),
      alive: d.observed.1.load(Ordering::SeqCst),
      timeouts: d.observed.0.load(Ordering::SeqCst),
      live_tasks: d.live_tasks.load(Ordering::SeqCst),
    })
  }
}

impl ReplayDriver for InjectedSchedulerTimersDriver {
  type State = InjectedSchedulerTimersState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => *self = Self::build(),
      | "setTimeout" => {
        let d = pick::<i64>(step, "d")?;
        let s = if d > 0 {
          ReceiveTimeoutSetting::Finite(Duration::from_millis(d as u64))
        } else {
          ReceiveTimeoutSetting::Undefined
        };
        self.tell(Cmd::Set(s));
      },
      | "sendInfluencing" => self.tell(Cmd::Tick),
      | "sendNonInfluencing" => self.tell(TransparentTick),
      | "advanceSystemClock" => {
        *self.clock.0.lock().unwrap() += Duration::from_millis(pick::<i64>(step, "delta")? as u64);
        self.system.run_until_idle();
      },
      | "timePasses" => self.manual.time_passes(Duration::from_millis(pick::<i64>(step, "delta")? as u64)),
      | "deliverCallback" => self.system.run_until_idle(),
      | "stopActor" => self.tell(Cmd::Stop),
      | other => return Err(io::Error::other(format!("unexpected injected scheduler action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for InjectedSchedulerTimersDriver {
  type State = InjectedSchedulerTimersState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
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
  let mutant = MbtMutant {
    name: "system_clock_fires_receive_timeout",
    from: "pure def firesOnSystemClock(at: int, sn: int): bool = false",
    to: "pure def firesOnSystemClock(at: int, sn: int): bool = at >= 0 and sn >= at",
    at: "advanceSystemClock",
    differs: |m: &InjectedSchedulerTimersState, r: &InjectedSchedulerTimersState| {
      m.setting == r.setting && m.alive == r.alive && m.timeouts == r.timeouts + 1
    },
  };
  assert_invariant_rejects(SPEC, SEED, STEPS, &mutant);
  assert_rejects_mutants::<InjectedSchedulerTimersDriver>(SPEC, SEED, SAMPLES, STEPS, &[mutant]);
}
