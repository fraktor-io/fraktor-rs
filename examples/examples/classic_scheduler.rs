// SPDX-License-Identifier: Apache-2.0

//! Classic `ActorSystem::scheduler()` example.
//!
//! Teaches:
//! - Scheduling a one-off message with `Scheduler::schedule_once_message`
//! - Scheduling a one-off closure with `Scheduler::schedule_once` and `FnSchedulerTask`
//! - Scheduling a recurring fixed-delay message with `Scheduler::schedule_with_fixed_delay_message`
//! - Scheduling a recurring fixed-rate message with `Scheduler::schedule_at_fixed_rate_message`
//! - Cancelling recurring schedules with `Cancellable::cancel` and `is_cancelled`
//! - Driving time deterministically via a manual `Clock` and `ActorSystem::set_clock`
//!
//! Pekko v2.0.0 reference:
//! - `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala` (`#schedule-one-off-message`,
//!   `#schedule-one-off-thunk`, `#schedule-recurring`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_scheduler`

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

use fraktor_examples::run_example;
const TICK_STEP: Duration = Duration::from_millis(10);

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

  fn now_millis(&self) -> u128 {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire)).as_millis()
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

struct TickActor {
  clock: Arc<ManualClock>,
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for TickActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(label) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    if let Ok(mut entries) = self.log.lock() {
      entries.push(format!("t={}ms: received {label}", self.clock.now_millis()));
    }
    Ok(())
  }
}

fn record(log: &Arc<Mutex<Vec<String>>>, clock: &ManualClock, event: String) {
  if let Ok(mut entries) = log.lock() {
    entries.push(format!("t={}ms: {event}", clock.now_millis()));
  }
}

fn drive_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK_STEP);
    clock.advance(delta);
    remaining -= delta;
    system.run_until_idle();
  }
}

fn run_one_off_schedules(
  system: &mut ActorSystem,
  clock: &Arc<ManualClock>,
  log: &Arc<Mutex<Vec<String>>>,
  tick_actor: &ActorRef,
) -> io::Result<()> {
  let scheduler = system.scheduler();
  let executor = system.default_task_executor();
  let dead_letters = system.dead_letters();

  let _one_off_msg = scheduler
    .schedule_once_message(
      Duration::from_millis(50),
      tick_actor.clone(),
      Message::new("foo"),
      dead_letters.clone(),
      Arc::clone(&executor),
    )
    .map_err(|err| io::Error::other(format!("schedule_once_message failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(50));

  let thunk_target = tick_actor.clone();
  let thunk_clock = Arc::clone(clock);
  let thunk_log = Arc::clone(log);
  let _one_off_thunk = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        record(&thunk_log, &thunk_clock, "thunk executed".to_string());
        thunk_target.tell(Message::new("from-thunk"), dead_letters.clone());
      })),
      executor,
    )
    .map_err(|err| io::Error::other(format!("schedule_once failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(50));
  Ok(())
}

fn run_recurring_schedules(
  system: &mut ActorSystem,
  clock: &Arc<ManualClock>,
  log: &Arc<Mutex<Vec<String>>>,
  tick_actor: &ActorRef,
) -> io::Result<()> {
  let scheduler = system.scheduler();
  let executor = system.default_task_executor();
  let dead_letters = system.dead_letters();

  let fixed_delay = scheduler
    .schedule_with_fixed_delay_message(
      Duration::ZERO,
      Duration::from_millis(50),
      tick_actor.clone(),
      Message::new("tick"),
      dead_letters.clone(),
      Arc::clone(&executor),
    )
    .map_err(|err| io::Error::other(format!("schedule_with_fixed_delay_message failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(100));

  let cancelled_delay = fixed_delay.cancel();
  record(
    log,
    clock,
    format!("cancelled fixed-delay returned={cancelled_delay} is_cancelled={}", fixed_delay.is_cancelled()),
  );
  drive_for(system, clock, Duration::from_millis(100));

  let fixed_rate = scheduler
    .schedule_at_fixed_rate_message(
      Duration::from_millis(50),
      Duration::from_millis(50),
      tick_actor.clone(),
      Message::new("rate-tick"),
      dead_letters,
      executor,
    )
    .map_err(|err| io::Error::other(format!("schedule_at_fixed_rate_message failed: {err:?}")))?;
  drive_for(system, clock, Duration::from_millis(100));

  let cancelled_rate = fixed_rate.cancel();
  record(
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
  let mut system = ActorSystem::with_setup("classic-scheduler", Arc::new(ChannelBoundary::new()), setup);
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let actor_clock = Arc::clone(&clock);
  let actor_log = Arc::clone(&log);
  let tick_actor =
    system.actor_of(Props::new(move || TickActor { clock: Arc::clone(&actor_clock), log: Arc::clone(&actor_log) }));
  system.run_until_idle();

  run_one_off_schedules(&mut system, &clock, &log, &tick_actor)?;
  run_recurring_schedules(&mut system, &clock, &log, &tick_actor)?;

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
