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

//! #938, #36: replays `crates/actor/kernel/specs/interface/system_scheduler_drive_contract.qnt`
//! traces on a real system that its caller drives, via `quint-connect`.
//!
//! One actor notes each payload it handles, and starts a timer of its own, sets
//! its receive timeout or lets time pass when a message asks for that. It notes
//! the timeout as payload 0. A drive or a wait is one call here and several steps
//! in the spec. The whole call runs at the step that begins it, and the replay
//! compares again once the spec has come to the end of the call: the payloads
//! in the order they were handled, the time, and what `run_one` or
//! `await_envelope` answered. The time a wait asks for passes on the clock of
//! the test, whether the wait polls the boundary or sleeps on its signal.
//!
//! The controls replay the spec's broken steps. A drive of the system fires the
//! due work, fires it before it delivers, and fires it in the order of its
//! deadlines and, within a tick, of the calls that scheduled it. A drain also
//! fires what comes due in it. The receive timeout takes its place in that
//! order. A wait ends for a due task and leaves the timeout behind it to the
//! next drive.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::result;
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use portable_atomic::{AtomicU64, Ordering};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::receive_timeout::{NotInfluenceReceiveTimeout, ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{Dispatchers, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, pick_enum, pick_i64, rejected_as_named, run_mbt_with_step, ChannelBoundary,
};
use fraktor_actor_port::executor::ExecutorSettings;
use fraktor_actor_port::{Clock, WakeSignal};

const SPEC: &str = "../../crates/actor/kernel/specs/interface/system_scheduler_drive_contract.qnt";
const SEED: &str = "0x938";
const SAMPLES: usize = 200;
const STEPS: usize = 40;
const TICK: Duration = Duration::from_millis(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
enum Observed {
  /// The spec has not come to the end of the call.
  InACall,
  AtRest {
    now: Duration,
    delivered: Vec<i64>,
    returned: bool,
  },
}

#[derive(Deserialize)]
struct SpecState {
  now: u32,
  actor: SpecActor,
  caller: SpecCaller,
}

#[derive(Deserialize)]
struct SpecActor {
  delivered: Vec<i64>,
}

#[derive(Deserialize)]
struct SpecCaller {
  call: SpecCall,
  returned: bool,
}

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum SpecCall {
  NoCall,
  RunOne,
  RunUntilIdle,
  AwaitWork,
}

impl From<SpecState> for Observed {
  fn from(SpecState { now, actor, caller }: SpecState) -> Self {
    match caller.call {
      | SpecCall::NoCall => Self::AtRest { now: TICK * now, delivered: actor.delivered, returned: caller.returned },
      | SpecCall::RunOne | SpecCall::RunUntilIdle | SpecCall::AwaitWork => Self::InACall,
    }
  }
}

/// The handle that drives the system.
#[derive(Deserialize)]
#[serde(tag = "tag")]
enum By {
  System,
  Weak,
}

#[derive(Default)]
struct ControlledClock(AtomicU64);

impl ControlledClock {
  fn pass(&self, time: Duration) {
    self.0.fetch_add(time.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// A sleep on this signal takes all the time it asks for.
impl WakeSignal for ControlledClock {
  fn notify(&self) {}

  fn wait(&self, max: Duration) -> bool {
    self.pass(max);
    false
  }
}

/// How a wait of the system passes the time.
#[derive(Clone, Copy)]
enum Waiting {
  Polls,
  Sleeps,
}

struct PassingTime {
  transport: ChannelBoundary,
  clock: Arc<ControlledClock>,
  waiting: Waiting,
}

impl ShardBoundary for PassingTime {
  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.poll().or_else(|| {
      self.clock.pass(max);
      None
    })
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    match self.waiting {
      | Waiting::Polls => None,
      | Waiting::Sleeps => Some(Arc::clone(&self.clock) as Arc<dyn WakeSignal>),
    }
  }

  fn close(&self) {
    self.transport.close();
  }
}

/// The payload the actor notes for its receive timeout.
const TIMEOUT: i64 = 0;

struct Payload(i64);

struct StartTimer {
  id: i64,
  delay: Duration,
}

struct StartTimeout(Duration);

/// Handling this payload takes time.
struct Work {
  id: i64,
  time: Duration,
}

// Only the actor itself sets and ends the timeout.
impl NotInfluenceReceiveTimeout for Payload {}
impl NotInfluenceReceiveTimeout for StartTimer {}
impl NotInfluenceReceiveTimeout for Work {}

struct Noting {
  delivered: Arc<Mutex<Vec<i64>>>,
  clock: Arc<ControlledClock>,
}

impl Actor for Noting {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(Payload(id)) = message.downcast_ref() {
      self.delivered.lock().push(*id);
    } else if let Some(Work { id, time }) = message.downcast_ref() {
      self.clock.pass(*time);
      self.delivered.lock().push(*id);
    } else if let Some(StartTimer { id, delay }) = message.downcast_ref() {
      context
        .timers()
        .start_single_timer(&format!("timer {id}"), Message::new(Payload(*id)), *delay)
        .expect("the scheduler takes the timer");
    } else if let Some(StartTimeout(delay)) = message.downcast_ref() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(*delay));
    } else if message.is::<ReceiveTimeout>() {
      self.delivered.lock().push(TIMEOUT);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    }
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  clock: Arc<ControlledClock>,
  actor: ActorRef,
  delivered: Arc<Mutex<Vec<i64>>>,
  asked: i64,
  in_a_call: bool,
  returned: bool,
}

fn ticks(step: &dyn StepView) -> Result<Duration> {
  Ok(TICK * u32::try_from(pick_i64(step, "ticks")?)?)
}

impl World {
  fn new(waiting: Waiting) -> Self {
    let clock = Arc::new(ControlledClock::default());
    let boundary = PassingTime { transport: ChannelBoundary::new(), clock: Arc::clone(&clock), waiting };
    // The dispatcher runs a mailbox for one message at a time, as in the spec.
    let one_message = ExecutorSettings::empty().with_throughput(1);
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK))
      .with_setup(Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, one_message));
    let mut system = ActorSystem::with_setup(
      "SystemSchedulerDrive",
      Arc::new(boundary),
      (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    system.register_not_influence_receive_timeout::<Payload>();
    system.register_not_influence_receive_timeout::<StartTimer>();
    system.register_not_influence_receive_timeout::<Work>();
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let (noted, passing) = (Arc::clone(&delivered), Arc::clone(&clock));
    let actor =
      system.actor_of(Props::new(move || Noting { delivered: Arc::clone(&noted), clock: Arc::clone(&passing) }));
    system.run_until_idle();
    Self { system, clock, actor, delivered, asked: 0, in_a_call: false, returned: false }
  }

  /// Messages are numbered in the order they are asked for, as in the spec.
  fn next_id(&mut self) -> i64 {
    self.asked += 1;
    self.asked
  }

  fn schedule(&mut self, delay: Duration) {
    let payload = Message::new(Payload(self.next_id()));
    let (sender, executor) = (self.system.dead_letters(), self.system.default_task_executor());
    let scheduled = self.system.scheduler().schedule_once_message(delay, self.actor.clone(), payload, sender, executor);
    scheduled.expect("the scheduler takes the message");
  }

  fn run_one(&mut self, by: By) -> bool {
    match by {
      | By::System => self.system.run_one(),
      | By::Weak => self.system.downgrade().run_one(),
    }
  }

  fn run_until_idle(&mut self, by: By) {
    match by {
      | By::System => self.system.run_until_idle(),
      | By::Weak => self.system.downgrade().run_until_idle(),
    }
  }

  fn await_envelope(&mut self, by: By, max: Duration) -> bool {
    match by {
      | By::System => self.system.await_envelope(max),
      | By::Weak => self.system.downgrade().await_envelope(max),
    }
  }

  fn take(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    match action {
      | "fire" | "deliver" | "deliverFirst" | "fireTimeout" | "sleep" => return Ok(()),
      | "bugFiresInCallOrder" | "bugFiresTickBackwards" | "bugFiresWheelFirst" => return Ok(()),
      | "bugFiresWhatWasDue" | "bugDeliversOn" | "bugFiresTableInWait" | "bugSleepsOn" => return Ok(()),
      | "finish" | "endWait" | "bugSkipsWheel" | "bugFiresLast" | "bugFinishesDrain" | "bugGivesUp" => {
        self.in_a_call = false;
        return Ok(());
      },
      | _ => self.returned = false,
    }
    match action {
      | "schedule" => self.schedule(ticks(step)?),
      | "tell" => {
        let payload = Payload(self.next_id());
        self.actor.tell(payload, self.system.dead_letters());
      },
      | "tellStartTimer" => {
        let start = StartTimer { id: self.next_id(), delay: ticks(step)? };
        self.actor.tell(start, self.system.dead_letters());
      },
      | "tellStartTimeout" => {
        self.next_id();
        self.actor.tell(StartTimeout(ticks(step)?), self.system.dead_letters());
      },
      | "tellWork" => {
        let work = Work { id: self.next_id(), time: ticks(step)? };
        self.actor.tell(work, self.system.dead_letters());
      },
      | "elapse" => self.clock.pass(ticks(step)?),
      | "runOne" => {
        self.returned = self.run_one(pick_enum(step, "d")?);
        self.in_a_call = true;
      },
      | "runUntilIdle" => {
        self.run_until_idle(pick_enum(step, "d")?);
        self.in_a_call = true;
      },
      | "awaitWork" => {
        self.returned = self.await_envelope(pick_enum(step, "d")?, ticks(step)?);
        self.in_a_call = true;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

struct SchedulerDriveDriver {
  waiting: Waiting,
  world: Option<World>,
}

impl SchedulerDriveDriver {
  fn new(waiting: Waiting) -> Self {
    Self { waiting, world: None }
  }
}

impl State<SchedulerDriveDriver> for Observed {
  fn from_driver(driver: &SchedulerDriveDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    if world.in_a_call {
      return Ok(Self::InACall);
    }
    let (now, delivered) = (world.clock.monotonic(), world.delivered.lock().clone());
    Ok(Self::AtRest { now, delivered, returned: world.returned })
  }
}

impl ReplayDriver for SchedulerDriveDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.world = Some(World::new(self.waiting));
      return Ok(());
    }
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init"))?.take(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SchedulerDriveDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_scheduler_drive_matches_quint_spec() {
  for waiting in [Waiting::Polls, Waiting::Sleeps] {
    let driver = SchedulerDriveDriver::new(waiting);
    run_mbt_with_step("system_scheduler_drive", SPEC, "step", SEED, SAMPLES, STEPS, driver);
  }
}

fn delivered(observed: &Observed) -> &[i64] {
  match observed {
    | Observed::InACall => &[],
    | Observed::AtRest { delivered, .. } => delivered,
  }
}

/// The payloads the model and the system handled at the first place where they
/// differ.
fn first_difference(model: &Observed, rust: &Observed) -> (Option<i64>, Option<i64>) {
  let (model, rust) = (delivered(model), delivered(rust));
  let alike = model.iter().zip(rust).take_while(|(model, rust)| model == rust).count();
  (model.get(alike).copied(), rust.get(alike).copied())
}

/// The system handled a payload that the drive of the model left waiting.
fn handles_more(model: &Observed, rust: &Observed) -> bool {
  let handled = |observed, id| delivered(observed).iter().filter(|&&handled| handled == id).count();
  delivered(rust).iter().any(|&id| handled(rust, id) > handled(model, id))
}

/// The system handled no fewer payloads than the model, and one of them earlier:
/// the drive of the model handled it after others or left it waiting.
fn handles_earlier(model: &Observed, rust: &Observed) -> bool {
  delivered(rust).len() >= delivered(model).len() && matches!(first_difference(model, rust), (_, Some(_)))
}

/// The system handled as many payloads as the model, in another order.
fn handles_in_another_order(model: &Observed, rust: &Observed) -> bool {
  delivered(rust).len() == delivered(model).len() && first_difference(model, rust) != (None, None)
}

/// The system handled the timeout where the model handled a later task.
fn handles_the_timeout_earlier(model: &Observed, rust: &Observed) -> bool {
  matches!(first_difference(model, rust), (Some(model), Some(TIMEOUT)) if model != TIMEOUT)
}

/// The model handled the timeout where the system had something before it.
fn handles_the_timeout_later(model: &Observed, rust: &Observed) -> bool {
  matches!(first_difference(model, rust), (Some(TIMEOUT), rust) if rust != Some(TIMEOUT))
}

/// The wait of the system told its caller of a task. The wait of the model
/// lasted to its end and told of nothing.
fn notices_the_task(model: &Observed, rust: &Observed) -> bool {
  let (Observed::AtRest { now: gave_up, returned: false, .. }, Observed::AtRest { now, returned: true, .. }) =
    (model, rust)
  else {
    return false;
  };
  now <= gave_up
}

fn rejected(step: &str, at: Option<&str>, differs: fn(&Observed, &Observed) -> bool) -> result::Result<(), String> {
  let config = Config {
    test_name: format!("system_scheduler_drive_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  let driver = SchedulerDriveDriver::new(Waiting::Polls);
  rejected_as_named(step, driver, at, differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
    } else {
      run_test(observed, config)
    }
  })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_drives_of_the_broken_steps() {
  assert_all_rejected([
    rejected("stepBugSkipsWheel", Some("bugSkipsWheel"), handles_more),
    // The task it leaves for the next drive can also show at a later `finish`.
    rejected("stepBugFiresLast", None, handles_earlier),
    rejected("stepBugFiresOnce", Some("bugFinishesDrain"), handles_more),
    rejected("stepBugFiresInCallOrder", Some("finish"), handles_in_another_order),
    rejected("stepBugFiresTickBackwards", Some("finish"), handles_in_another_order),
    rejected("stepBugFiresWheelFirst", Some("finish"), handles_the_timeout_earlier),
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_waits_of_the_broken_steps() {
  assert_all_rejected([
    rejected("stepBugFiresTableInWait", Some("finish"), handles_the_timeout_later),
    rejected("stepBugIgnoresWheel", Some("bugGivesUp"), notices_the_task),
  ]);
}
