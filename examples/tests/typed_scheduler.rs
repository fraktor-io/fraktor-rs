// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed scheduler example.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_port::Clock;
use fraktor_actor_typed::actor_system::ActorSystem;
use fraktor_examples::typed_scheduler::{drive_for, tick_actor, ManualClock, TickCommand, TICK_STEP};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn build_system(name: &str) -> (ActorSystem<TickCommand>, Arc<ManualClock>, Arc<Mutex<Vec<String>>>) {
  let clock = Arc::new(ManualClock::new());
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup(
    tick_actor(Arc::clone(&clock), Arc::clone(&log)),
    name,
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.classic().set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  system.run_until_idle();
  (system, clock, log)
}

#[test]
fn typed_scheduler_runs_one_off_and_recurring_tasks_and_stops_on_cancel() {
  let (mut system, clock, log) = build_system("typed-scheduler-test");
  let scheduler = system.scheduler();
  let executor = system.classic().default_task_executor();
  let target = system.guardian().clone();

  target.tell(TickCommand::ScheduleSelfOnce { delay: Duration::from_millis(50), label: "once" });
  system.run_until_idle();
  drive_for(&mut system, &clock, Duration::from_millis(50));

  let delay_target = target.clone();
  let fixed_delay = scheduler
    .schedule_with_fixed_delay(
      Duration::ZERO,
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        delay_target.tell(TickCommand::Label("delay"));
      })),
      Arc::clone(&executor),
    )
    .expect("fixed-delay schedule succeeds");
  drive_for(&mut system, &clock, Duration::from_millis(100));
  assert!(fixed_delay.cancel(), "first cancel returns true");
  assert!(fixed_delay.is_cancelled());
  assert!(!fixed_delay.cancel(), "second cancel returns false");
  drive_for(&mut system, &clock, Duration::from_millis(100));

  let fixed_rate = scheduler
    .schedule_at_fixed_rate(
      Duration::from_millis(50),
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        target.tell(TickCommand::Label("rate"));
      })),
      executor,
    )
    .expect("fixed-rate schedule succeeds");
  drive_for(&mut system, &clock, Duration::from_millis(100));
  assert!(fixed_rate.cancel(), "rate cancel returns true");
  drive_for(&mut system, &clock, Duration::from_millis(100));

  assert_eq!(
    *log.lock().expect("log lock"),
    vec![
      "t=50ms: received once",
      "t=50ms: received delay",
      "t=100ms: received delay",
      "t=150ms: received delay",
      "t=300ms: received rate",
      "t=350ms: received rate",
    ]
  );

  let terminated = system.terminate();
  system.run_until_idle();
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  terminated.await_result(timeout).expect("system terminates cleanly");
}

#[test]
fn typed_scheduler_rejects_zero_period_and_post_shutdown_scheduling() {
  let (mut system, _clock, _log) = build_system("typed-scheduler-negative-test");
  let scheduler = system.scheduler();
  let executor = system.classic().default_task_executor();

  let zero_delay = scheduler.schedule_with_fixed_delay(
    Duration::ZERO,
    Duration::ZERO,
    Arc::new(FnSchedulerTask::new(|| {})),
    Arc::clone(&executor),
  );
  assert!(matches!(zero_delay, Err(ScheduleError::InvalidPeriod(_))));

  let zero_rate = scheduler.schedule_at_fixed_rate(
    Duration::ZERO,
    Duration::ZERO,
    Arc::new(FnSchedulerTask::new(|| {})),
    Arc::clone(&executor),
  );
  assert!(matches!(zero_rate, Err(ScheduleError::InvalidPeriod(_))));

  let terminated = system.terminate();
  system.run_until_idle();
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  terminated.await_result(timeout).expect("system terminates cleanly");

  let after_shutdown =
    scheduler.schedule_once(Duration::from_millis(10), Arc::new(FnSchedulerTask::new(|| {})), executor);
  assert!(matches!(after_shutdown, Err(ScheduleError::SchedulerShutDown(_))));
}
