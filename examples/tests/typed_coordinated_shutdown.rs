// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed `CoordinatedShutdown` example.

use std::{
  error::Error,
  future::ready,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownError;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, adapter::typed::TypedActorRefOps, behavior::Behaviors};
use fraktor_examples::typed_coordinated_shutdown::{
  record_event, worker_guardian, UserInitiatedShutdown, WorkerCommand,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

type TaskResult = Result<(), Box<dyn Error + Send + Sync>>;

fn quiet_setup() -> ActorSystemSetup {
  ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
}

fn drive_until<T: Send + 'static>(system: &mut ActorSystem<T>, done: impl Fn(&ActorSystem<T>) -> bool) -> bool {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while Instant::now() < deadline {
    system.run_until_idle();
    if done(system) {
      return true;
    }
    thread::yield_now();
  }
  false
}

#[test]
fn custom_reason_runs_phases_in_order_skips_cancelled_task_and_stops_typed_worker() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let worker_slot = Arc::new(Mutex::new(None));
  let mut system = ActorSystem::with_setup(
    worker_guardian(Arc::clone(&log), Arc::clone(&worker_slot)),
    "typed-cs-custom-test",
    Arc::new(ChannelBoundary::new()),
    quiet_setup(),
  );
  system.run_until_idle();

  let worker = worker_slot.lock().expect("worker slot lock").take().expect("worker should start");
  let classic_worker = worker.to_classic().expect("local typed worker has classic ref");
  let shutdown = system.classic_system_mut().register_extension(&CoordinatedShutdownId).expect("extension registers");

  let flush_log = Arc::clone(&log);
  shutdown
    .add_task("before-service-unbind", "flush-state", move || {
      record_event(&flush_log, "before-service-unbind:flush-state");
      ready(TaskResult::Ok(()))
    })
    .expect("add_task succeeds");

  let cancelled_log = Arc::clone(&log);
  let cancellable = shutdown
    .add_cancellable_task("before-service-unbind", "cancelled-cleanup", move || {
      record_event(&cancelled_log, "before-service-unbind:cancelled-cleanup");
      ready(TaskResult::Ok(()))
    })
    .expect("add_cancellable_task succeeds");
  assert!(cancellable.cancel(), "first cancellation succeeds");
  assert!(cancellable.is_cancelled(), "task reports cancelled");
  assert!(cancellable.cancel(), "CoordinatedShutdown cancel returns true idempotently");

  shutdown
    .add_actor_termination_task(
      "service-unbind",
      "stop-worker",
      &classic_worker,
      Some(Message::new(WorkerCommand::Stop)),
    )
    .expect("add_actor_termination_task succeeds");

  let after_log = Arc::clone(&log);
  shutdown
    .add_task("service-requests-done", "after-worker-stopped", move || {
      record_event(&after_log, "service-requests-done:after-worker-stopped");
      ready(TaskResult::Ok(()))
    })
    .expect("add_task succeeds");

  let done = shutdown.run(UserInitiatedShutdown);
  assert!(
    drive_until(&mut system, |sys| done.is_completed() && sys.when_terminated().is_completed()),
    "coordinated shutdown should complete"
  );
  assert!(matches!(done.result(), Some(Ok(()))));
  assert_eq!(
    *log.lock().expect("log lock"),
    vec![
      "before-service-unbind:flush-state",
      "service-unbind:worker:received_stop",
      "service-unbind:worker:post_stop",
      "service-requests-done:after-worker-stopped",
    ]
  );
  assert_eq!(format!("{:?}", shutdown.shutdown_reason().expect("reason recorded")), "UserInitiatedShutdown");
}

#[test]
fn system_terminate_triggers_coordinated_shutdown_with_terminate_reason() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut system = ActorSystem::with_setup(
    Behaviors::empty::<()>(),
    "typed-cs-terminate-test",
    Arc::new(ChannelBoundary::new()),
    quiet_setup(),
  );
  let shutdown = system.classic_system_mut().register_extension(&CoordinatedShutdownId).expect("extension registers");

  let task_log = Arc::clone(&log);
  shutdown
    .add_task("before-service-unbind", "on-system-terminate", move || {
      record_event(&task_log, "before-service-unbind:on-system-terminate");
      ready(TaskResult::Ok(()))
    })
    .expect("add_task succeeds");

  let terminated = system.terminate();
  assert!(drive_until(&mut system, |_| terminated.is_completed()), "system should terminate");
  assert_eq!(*log.lock().expect("log lock"), vec!["before-service-unbind:on-system-terminate"]);
  assert_eq!(format!("{:?}", shutdown.shutdown_reason().expect("reason recorded")), "ActorSystemTerminateReason");
}

#[test]
fn add_task_rejects_unknown_phase_and_empty_task_name() {
  let mut system = ActorSystem::with_setup(
    Behaviors::empty::<()>(),
    "typed-cs-negative-test",
    Arc::new(ChannelBoundary::new()),
    quiet_setup(),
  );
  let shutdown = system.classic_system_mut().register_extension(&CoordinatedShutdownId).expect("extension registers");

  let unknown = shutdown.add_task("nonexistent-phase", "bad", || ready(TaskResult::Ok(())));
  assert!(matches!(unknown, Err(CoordinatedShutdownError::UnknownTaskPhase { .. })));

  let empty_name = shutdown.add_task("before-service-unbind", "", || ready(TaskResult::Ok(())));
  assert!(matches!(empty_name, Err(CoordinatedShutdownError::EmptyTaskName)));

  let terminated = system.terminate();
  assert!(drive_until(&mut system, |_| terminated.is_completed()), "system should terminate");
}
