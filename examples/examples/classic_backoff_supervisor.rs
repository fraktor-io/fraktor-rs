// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.
//! Classic `BackoffSupervisor`: restarting stopped and failed children with exponential backoff.
//!
//! Teaches:
//! - Forwarding messages through `BackoffSupervisor` to its supervised child (`Echo`)
//! - Restarting a stopped child (`BackoffOpts::on_stop`) and a failed child
//!   (`BackoffOpts::on_failure`) with `3s`..`30s` exponential backoff and `0.2` jitter
//! - Holding the restart count until `BackoffSupervisor::reset()` (`with_manual_reset`) and
//!   pairing `on_stop` with `with_default_stopping_strategy`
//! - Resetting the restart count automatically (`with_auto_reset(10s)`) alongside a custom
//!   `SupervisorStrategy::with_decider`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/pattern/BackoffSupervisorDocSpec.scala` (`#backoff-stop`,
//!   `#backoff-fail`, `#backoff-custom-stop`, `#backoff-custom-fail`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_backoff_supervisor`

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::pattern::backoff::BackoffSupervisor;
use fraktor_actor_kernel::kernel::pattern::backoff::CurrentChild;
use fraktor_actor_kernel::kernel::pattern::backoff::RestartCount;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_examples::{
  classic_backoff_supervisor::{
    backoff_custom_fail_props, backoff_custom_stop_props, backoff_fail_props, backoff_stop_props, MyException,
  },
  run_example,
};

const TICK_STEP: Duration = Duration::from_millis(10);
const BEFORE_MIN_BACKOFF: Duration = Duration::from_millis(2_900);
const REMAINDER_PAST_FIRST_JITTER: Duration = Duration::from_millis(800);
const PAST_FIRST_JITTER: Duration = Duration::from_millis(3_700);
const PAST_AUTO_RESET: Duration = Duration::from_millis(10_100);
const TERMINATE_TIMEOUT: Duration = Duration::from_secs(5);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

fn drive_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK_STEP);
    clock.advance(delta);
    remaining -= delta;
    for _ in 0..1_000 {
      if !matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {
        break;
      }
    }
    system.run_until_idle();
  }
}

fn spawn_supervisor(system: &mut ActorSystem, props: Props, name: &str) -> io::Result<ActorRef> {
  let supervisor =
    system.actor_of_named(props, name).map_err(|err| io::Error::other(format!("spawn {name} failed: {err:?}")))?;
  system.run_until_idle();
  Ok(supervisor)
}

fn ask_current_child(system: &mut ActorSystem, supervisor: &ActorRef) -> io::Result<Option<ActorRef>> {
  let future = supervisor.ask(BackoffSupervisor::get_current_child());
  system.run_until_idle();
  let reply = future
    .try_await_result(Duration::ZERO)
    .map_err(|err| io::Error::other(format!("GetCurrentChild failed: {err:?}")))?;
  let current = reply.downcast_ref::<CurrentChild>().ok_or_else(|| io::Error::other("reply was not CurrentChild"))?;
  Ok(current.actor_ref().cloned())
}

fn ask_restart_count(system: &mut ActorSystem, supervisor: &ActorRef) -> io::Result<u32> {
  let future = supervisor.ask(BackoffSupervisor::get_restart_count());
  system.run_until_idle();
  let reply = future
    .try_await_result(Duration::ZERO)
    .map_err(|err| io::Error::other(format!("GetRestartCount failed: {err:?}")))?;
  let count = reply.downcast_ref::<RestartCount>().ok_or_else(|| io::Error::other("reply was not RestartCount"))?;
  Ok(count.count())
}

fn ask_echo(system: &mut ActorSystem, supervisor: &ActorRef, text: &'static str) -> io::Result<&'static str> {
  let future = supervisor.ask(text);
  system.run_until_idle();
  let reply =
    future.try_await_result(Duration::ZERO).map_err(|err| io::Error::other(format!("echo failed: {err:?}")))?;
  reply.downcast_ref::<&'static str>().copied().ok_or_else(|| io::Error::other("echo reply was not &'static str"))
}

fn run_on_stop(system: &mut ActorSystem, clock: &ManualClock, out: &mut dyn Write) -> io::Result<()> {
  let supervisor = spawn_supervisor(system, backoff_stop_props().map_err(io::Error::other)?, "echoSupervisorStop")?;
  writeln!(out, "[backoff-stop] echo: {}", ask_echo(system, &supervisor, "hello")?)?;

  let initial = ask_current_child(system, &supervisor)?.ok_or_else(|| io::Error::other("initial child missing"))?;
  initial.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  drive_for(system, clock, BEFORE_MIN_BACKOFF);
  writeln!(out, "[backoff-stop] child present before 3s: {}", ask_current_child(system, &supervisor)?.is_some())?;

  drive_for(system, clock, REMAINDER_PAST_FIRST_JITTER);
  let restarted = ask_current_child(system, &supervisor)?;
  writeln!(
    out,
    "[backoff-stop] new child present by 3.6s: {}",
    restarted.as_ref().is_some_and(|child| child != &initial)
  )?;
  writeln!(out, "[backoff-stop] echo after restart: {}", ask_echo(system, &supervisor, "after stop")?)?;
  Ok(())
}

fn run_on_failure(system: &mut ActorSystem, clock: &ManualClock, out: &mut dyn Write) -> io::Result<()> {
  let supervisor = spawn_supervisor(system, backoff_fail_props().map_err(io::Error::other)?, "echoSupervisorFail")?;
  let initial = ask_current_child(system, &supervisor)?.ok_or_else(|| io::Error::other("initial child missing"))?;

  supervisor.tell(MyException, system.dead_letters());
  system.run_until_idle();

  drive_for(system, clock, BEFORE_MIN_BACKOFF);
  writeln!(out, "[backoff-fail] child present before 3s: {}", ask_current_child(system, &supervisor)?.is_some())?;

  drive_for(system, clock, REMAINDER_PAST_FIRST_JITTER);
  let restarted = ask_current_child(system, &supervisor)?;
  writeln!(
    out,
    "[backoff-fail] new child present by 3.6s: {}",
    restarted.as_ref().is_some_and(|child| child != &initial)
  )?;
  writeln!(out, "[backoff-fail] echo after restart: {}", ask_echo(system, &supervisor, "after failure")?)?;
  Ok(())
}

fn run_custom_stop(system: &mut ActorSystem, clock: &ManualClock, out: &mut dyn Write) -> io::Result<()> {
  let supervisor =
    spawn_supervisor(system, backoff_custom_stop_props().map_err(io::Error::other)?, "echoSupervisorCustomStop")?;
  supervisor.tell(MyException, system.dead_letters());
  drive_for(system, clock, PAST_FIRST_JITTER);
  drive_for(system, clock, PAST_AUTO_RESET);
  writeln!(
    out,
    "[backoff-custom-stop] restart count before manual reset: {}",
    ask_restart_count(system, &supervisor)?
  )?;

  supervisor.tell(BackoffSupervisor::reset(), system.dead_letters());
  system.run_until_idle();
  writeln!(out, "[backoff-custom-stop] restart count after manual reset: {}", ask_restart_count(system, &supervisor)?)?;
  Ok(())
}

fn run_custom_fail(system: &mut ActorSystem, clock: &ManualClock, out: &mut dyn Write) -> io::Result<()> {
  let supervisor =
    spawn_supervisor(system, backoff_custom_fail_props().map_err(io::Error::other)?, "echoSupervisorCustomFail")?;
  supervisor.tell(MyException, system.dead_letters());
  drive_for(system, clock, PAST_FIRST_JITTER);
  writeln!(out, "[backoff-custom-fail] restart count after restart: {}", ask_restart_count(system, &supervisor)?)?;

  drive_for(system, clock, PAST_AUTO_RESET);
  writeln!(
    out,
    "[backoff-custom-fail] restart count after 10s auto reset: {}",
    ask_restart_count(system, &supervisor)?
  )?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = Arc::new(ManualClock::new());
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-backoff-supervisor", Arc::new(ChannelBoundary::new()), setup);

  run_on_stop(&mut system, &clock, out)?;
  run_on_failure(&mut system, &clock, out)?;
  run_custom_stop(&mut system, &clock, out)?;
  run_custom_fail(&mut system, &clock, out)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TERMINATE_TIMEOUT);
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
