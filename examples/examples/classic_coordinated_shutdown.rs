// SPDX-License-Identifier: Apache-2.0

//! Classic `CoordinatedShutdown` phases, cancellable tasks, actor termination tasks, and custom reasons.
//!
//! Teaches:
//! - Registering `CoordinatedShutdown` via `CoordinatedShutdownId`
//! - Adding phase tasks with `CoordinatedShutdown::add_task` (`#coordinated-shutdown-addTask`)
//! - Adding and cancelling a task with `CoordinatedShutdown::add_cancellable_task`
//!   (`#coordinated-shutdown-cancellable`)
//! - Stopping an actor and awaiting its termination with `CoordinatedShutdown::add_actor_termination_task`
//!   (`#coordinated-shutdown-addActorTerminationTask`)
//! - Running shutdown with a custom `Reason` (`CoordinatedShutdown::run`) and via `ActorSystem::terminate`
//!   (`#coordinated-shutdown-run`)
//!
//! Pekko v2.0.0 sources:
//! - `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala`
//!   (`#coordinated-shutdown-addTask`, `#coordinated-shutdown-cancellable`, `#coordinated-shutdown-run`)
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala`
//!   (`#coordinated-shutdown-addActorTerminationTask`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_coordinated_shutdown`

use std::{
  error::Error,
  future::ready,
  io::{self, Write},
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::Reason;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
type EventLog = Arc<Mutex<Vec<String>>>;
type TaskResult = Result<(), Box<dyn Error + Send + Sync>>;

fn record(log: &EventLog, entry: impl Into<String>) {
  if let Ok(mut entries) = log.lock() {
    entries.push(entry.into());
  }
}

#[derive(Debug)]
struct UserInitiatedShutdown;

impl Reason for UserInitiatedShutdown {}

struct StopWorker;

struct ManagedWorker {
  log: EventLog,
}

impl Actor for ManagedWorker {
  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "service-unbind:worker:post_stop");
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<StopWorker>().is_some() {
      record(&self.log, "service-unbind:worker:received_stop");
      ctx.stop(&ctx.self_ref());
    };
    Ok(())
  }
}

fn drive_until<F>(system: &mut ActorSystem, done: F) -> io::Result<()>
where
  F: Fn(&ActorSystem) -> bool,
{
  let deadline = Instant::now() + Duration::from_secs(5);
  while Instant::now() < deadline {
    system.run_until_idle();
    if done(system) {
      return Ok(());
    }
    thread::sleep(Duration::from_millis(5));
  }
  Err(io::Error::other("timed out waiting for coordinated shutdown"))
}

fn demo_custom_reason_shutdown(out: &mut dyn Write) -> io::Result<()> {
  let log: EventLog = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("coordinated-shutdown-custom", Arc::new(ChannelBoundary::new()), setup);
  let shutdown = system
    .register_extension(&CoordinatedShutdownId)
    .map_err(|err| io::Error::other(format!("failed to register CoordinatedShutdown: {err:?}")))?;

  let worker_log = Arc::clone(&log);
  let worker = system.actor_of(Props::new(move || ManagedWorker { log: Arc::clone(&worker_log) }));
  system.run_until_idle();

  let flush_log = Arc::clone(&log);
  shutdown
    .add_task("before-service-unbind", "flush-state", move || {
      record(&flush_log, "before-service-unbind:flush-state");
      ready(TaskResult::Ok(()))
    })
    .map_err(|err| io::Error::other(format!("add_task failed: {err:?}")))?;

  let cancelled_log = Arc::clone(&log);
  let cancellable = shutdown
    .add_cancellable_task("before-service-unbind", "cancelled-cleanup", move || {
      record(&cancelled_log, "before-service-unbind:cancelled-cleanup");
      ready(TaskResult::Ok(()))
    })
    .map_err(|err| io::Error::other(format!("add_cancellable_task failed: {err:?}")))?;
  let cancelled_ok = cancellable.cancel();

  shutdown
    .add_actor_termination_task("service-unbind", "stop-worker", &worker, Some(Message::new(StopWorker)))
    .map_err(|err| io::Error::other(format!("add_actor_termination_task failed: {err:?}")))?;

  let after_log = Arc::clone(&log);
  shutdown
    .add_task("service-requests-done", "after-worker-stopped", move || {
      record(&after_log, "service-requests-done:after-worker-stopped");
      ready(TaskResult::Ok(()))
    })
    .map_err(|err| io::Error::other(format!("add_task failed: {err:?}")))?;

  let done = shutdown.run(UserInitiatedShutdown);
  drive_until(&mut system, |sys| done.is_completed() && sys.when_terminated().is_completed())?;

  let run_ok = matches!(done.result(), Some(Ok(())));
  let reason_label =
    shutdown.shutdown_reason().map(|reason| format!("{reason:?}")).unwrap_or_else(|| String::from("None"));

  writeln!(out, "[custom_reason_shutdown]")?;
  writeln!(out, "  cancelled_ok={cancelled_ok}")?;
  if let Ok(entries) = log.lock() {
    for entry in entries.iter() {
      writeln!(out, "  {entry}")?;
    }
  }
  writeln!(out, "  reason={reason_label}")?;
  writeln!(out, "  run_ok={run_ok}")?;
  writeln!(out, "  system_terminated={}", system.when_terminated().is_completed())?;
  Ok(())
}

fn demo_system_terminate_shutdown(out: &mut dyn Write) -> io::Result<()> {
  let log: EventLog = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("coordinated-shutdown-terminate", Arc::new(ChannelBoundary::new()), setup);
  let shutdown = system
    .register_extension(&CoordinatedShutdownId)
    .map_err(|err| io::Error::other(format!("failed to register CoordinatedShutdown: {err:?}")))?;

  let task_log = Arc::clone(&log);
  shutdown
    .add_task("before-service-unbind", "on-system-terminate", move || {
      record(&task_log, "before-service-unbind:on-system-terminate");
      ready(TaskResult::Ok(()))
    })
    .map_err(|err| io::Error::other(format!("add_task failed: {err:?}")))?;

  let terminated = system.terminate();
  drive_until(&mut system, |_| terminated.is_completed())?;

  let reason_label =
    shutdown.shutdown_reason().map(|reason| format!("{reason:?}")).unwrap_or_else(|| String::from("None"));

  writeln!(out, "[system_terminate_shutdown]")?;
  if let Ok(entries) = log.lock() {
    for entry in entries.iter() {
      writeln!(out, "  {entry}")?;
    }
  }
  writeln!(out, "  reason={reason_label}")?;
  writeln!(out, "  system_terminated={}", terminated.is_completed())?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  demo_custom_reason_shutdown(out)?;
  demo_system_terminate_shutdown(out)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
