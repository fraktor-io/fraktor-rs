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

//! #938, #36: replays `crates/actor/bundle/specs/system_scheduler_drive.qnt`
//! traces on a real system that its caller drives, via `quint-connect`.
//!
//! One actor notes each payload it handles, and starts a timer of its own when
//! a message asks for one. A drive is one call here and several steps in the
//! spec. The whole call runs at the step that begins it, and the replay
//! compares again once the spec has come to the end of the call: the payloads
//! in the order they were handled, and what `run_one` answered.
//!
//! The controls replay the spec's broken steps. A drive of the system fires the
//! due work, fires it before it delivers, and fires it in the order of its
//! deadlines and, within a tick, of the calls that scheduled it.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::result;
use core::time::Duration;
use std::io;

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
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, pick_enum, pick_i64, rejected_as_named, run_mbt_with_step, ChannelBoundary,
};
use fraktor_actor_port::Clock;

const SPEC: &str = "../../crates/actor/bundle/specs/system_scheduler_drive.qnt";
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
    delivered: Vec<i64>,
    returned: bool,
  },
}

#[derive(Deserialize)]
struct SpecState {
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
}

impl From<SpecState> for Observed {
  fn from(SpecState { actor, caller }: SpecState) -> Self {
    match caller.call {
      | SpecCall::NoCall => Self::AtRest { delivered: actor.delivered, returned: caller.returned },
      | SpecCall::RunOne | SpecCall::RunUntilIdle => Self::InACall,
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

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct Payload(i64);

struct StartTimer {
  id: i64,
  delay: Duration,
}

struct Noting(Arc<Mutex<Vec<i64>>>);

impl Actor for Noting {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(Payload(id)) = message.downcast_ref() {
      self.0.lock().push(*id);
    } else if let Some(StartTimer { id, delay }) = message.downcast_ref() {
      context.timers().start_single_timer(&format!("timer {id}"), Message::new(Payload(*id)), *delay);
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

fn ticks(step: &Step) -> Result<Duration> {
  Ok(TICK * u32::try_from(pick_i64(step, "ticks")?)?)
}

impl World {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK));
    let mut system = ActorSystem::with_setup("SystemSchedulerDrive", Arc::new(ChannelBoundary::new()), setup);
    let clock = Arc::new(ControlledClock::default());
    system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&delivered);
    let actor = system.actor_of(Props::new(move || Noting(Arc::clone(&noted))));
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

  fn take(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    match action {
      | "fire" | "deliver" | "deliverFirst" | "bugFiresInCallOrder" | "bugFiresTickBackwards" => return Ok(()),
      | "finish" | "bugSkipsWheel" | "bugFiresLast" => {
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
      | "elapse" => {
        self.clock.0.fetch_add(ticks(step)?.as_nanos() as u64, Ordering::SeqCst);
      },
      | "runOne" => {
        self.returned = self.run_one(pick_enum(step, "d")?);
        self.in_a_call = true;
      },
      | "runUntilIdle" => {
        self.run_until_idle(pick_enum(step, "d")?);
        self.in_a_call = true;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

#[derive(Default)]
struct SchedulerDriveDriver {
  world: Option<World>,
}

impl State<SchedulerDriveDriver> for Observed {
  fn from_driver(driver: &SchedulerDriveDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    if world.in_a_call {
      return Ok(Self::InACall);
    }
    Ok(Self::AtRest { delivered: world.delivered.lock().clone(), returned: world.returned })
  }
}

impl Driver for SchedulerDriveDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "init" {
      self.world = Some(World::new());
      return Ok(());
    }
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init"))?.take(step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_scheduler_drive_matches_quint_spec() {
  let driver = SchedulerDriveDriver::default();
  run_mbt_with_step("system_scheduler_drive", SPEC, "step", SEED, SAMPLES, STEPS, driver);
}

/// The system handled a payload that the drive of the model left waiting.
fn handles_more(model: &Observed, rust: &Observed) -> bool {
  let (Observed::AtRest { delivered: model, .. }, Observed::AtRest { delivered: rust, .. }) = (model, rust) else {
    return false;
  };
  rust.iter().any(|id| !model.contains(id))
}

/// The system handled as many payloads as the model, in another order.
fn handles_in_another_order(model: &Observed, rust: &Observed) -> bool {
  let (Observed::AtRest { delivered: model, .. }, Observed::AtRest { delivered: rust, .. }) = (model, rust) else {
    return false;
  };
  rust.len() == model.len() && rust != model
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
  rejected_as_named(step, SchedulerDriveDriver::default(), at, differs, |observed| run_test(observed, config))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_drives_of_the_broken_steps() {
  assert_all_rejected([
    rejected("stepBugSkipsWheel", Some("bugSkipsWheel"), handles_more),
    // The task it leaves for the next drive can also show at a later `finish`.
    rejected("stepBugFiresLast", None, handles_more),
    rejected("stepBugFiresInCallOrder", Some("finish"), handles_in_another_order),
    rejected("stepBugFiresTickBackwards", Some("finish"), handles_in_another_order),
  ]);
}
