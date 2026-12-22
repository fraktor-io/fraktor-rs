// SPDX-License-Identifier: Apache-2.0

//! Typed `ActorSystem::scheduler()` and `ActorContext::schedule_once` example.
//!
//! Teaches:
//! - Scheduling a one-off typed message with `ActorContext::schedule_once`
//! - Scheduling a one-off closure with `ActorSystem::scheduler().schedule_once` and `FnSchedulerTask`
//! - Scheduling a recurring fixed-delay task with `Scheduler::schedule_with_fixed_delay`
//! - Scheduling a recurring fixed-rate task with `Scheduler::schedule_at_fixed_rate`
//! - Cancelling recurring schedules with `Cancellable::cancel` and `is_cancelled`
//! - Driving time deterministically via a manual `Clock` and `ActorSystem::classic().set_clock`
//!
//! Pekko v2.0.0 reference:
//! - `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala` (`#schedule-one-off-message`,
//!   `#schedule-one-off-thunk`, `#schedule-recurring`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_scheduler`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_port::Clock;
use fraktor_actor_typed::actor_system::ActorSystem;
use fraktor_examples::{
  run_example,
  typed_scheduler::{drive_for, record_at, tick_actor, ManualClock, TickCommand, TICK_STEP},
};

fn run_one_off_schedules(
  system: &mut ActorSystem<TickCommand>,
  clock: &Arc<ManualClock>,
  log: &Arc<Mutex<Vec<String>>>,
) -> io::Result<()> {
  let scheduler = system.scheduler();
  let executor = system.classic().default_task_executor();
  let target = system.guardian().clone();

  target.tell(TickCommand::ScheduleSelfOnce { delay: Duration::from_millis(50), label: "foo" });
  system.run_until_idle();
  drive_for(system, clock, Duration::from_millis(50));

  let thunk_target = target;
  let thunk_clock = Arc::clone(clock);
  let thunk_log = Arc::clone(log);
  let _one_off_thunk = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        record_at(&thunk_log, &thunk_clock, "thunk executed");
        thunk_target.tell(TickCommand::Label("from-thunk"));
      })),
      executor,
    )
    .map_err(|err| io::Error::other(format!("schedule_once failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(50));
  Ok(())
}

fn run_recurring_schedules(
  system: &mut ActorSystem<TickCommand>,
  clock: &Arc<ManualClock>,
  log: &Arc<Mutex<Vec<String>>>,
) -> io::Result<()> {
  let scheduler = system.scheduler();
  let executor = system.classic().default_task_executor();
  let target = system.guardian().clone();

  let delay_target = target.clone();
  let fixed_delay = scheduler
    .schedule_with_fixed_delay(
      Duration::ZERO,
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        delay_target.tell(TickCommand::Label("tick"));
      })),
      Arc::clone(&executor),
    )
    .map_err(|err| io::Error::other(format!("schedule_with_fixed_delay failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(100));

  let cancelled_delay = fixed_delay.cancel();
  record_at(
    log,
    clock,
    format!("cancelled fixed-delay returned={cancelled_delay} is_cancelled={}", fixed_delay.is_cancelled()),
  );
  drive_for(system, clock, Duration::from_millis(100));

  let fixed_rate = scheduler
    .schedule_at_fixed_rate(
      Duration::from_millis(50),
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        target.tell(TickCommand::Label("rate-tick"));
      })),
      executor,
    )
    .map_err(|err| io::Error::other(format!("schedule_at_fixed_rate failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(100));

  let cancelled_rate = fixed_rate.cancel();
  record_at(
    log,
    clock,
    format!("cancelled fixed-rate returned={cancelled_rate} is_cancelled={}", fixed_rate.is_cancelled()),
  );
  drive_for(system, clock, Duration::from_millis(100));
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = Arc::new(ManualClock::new());
  let log = Arc::new(Mutex::new(Vec::new()));

  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup(
    tick_actor(Arc::clone(&clock), Arc::clone(&log)),
    "typed-scheduler",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.classic().set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  system.run_until_idle();

  run_one_off_schedules(&mut system, &clock, &log)?;
  run_recurring_schedules(&mut system, &clock, &log)?;

  let entries = log.lock().map_err(|err| io::Error::other(format!("scheduler log lock poisoned: {err}")))?;
  for entry in entries.iter() {
    writeln!(out, "{entry}")?;
  }
  drop(entries);

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
