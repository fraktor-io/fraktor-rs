// SPDX-License-Identifier: Apache-2.0

//! Shared behaviors and types for the typed `CoordinatedShutdown` example.

mod user_initiated_shutdown;
mod worker_command;

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};

pub use user_initiated_shutdown::UserInitiatedShutdown;
pub use worker_command::WorkerCommand;

/// Appends an event entry to the shared log.
pub fn record_event(log: &Arc<Mutex<Vec<String>>>, entry: impl Into<String>) {
  if let Ok(mut entries) = log.lock() {
    entries.push(entry.into());
  }
}

/// Typed worker that stops itself on [`WorkerCommand::Stop`] and records `PostStop`.
pub fn managed_worker(log: Arc<Mutex<Vec<String>>>) -> Behavior<WorkerCommand> {
  let stop_log = Arc::clone(&log);
  Behaviors::receive_with_signal(
    move |_ctx, command| match command {
      | WorkerCommand::Stop => {
        record_event(&stop_log, "service-unbind:worker:received_stop");
        Behaviors::stopped()
      },
    },
    move |_ctx, signal| match signal {
      | Signal::PostStop => {
        record_event(&log, "service-unbind:worker:post_stop");
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

/// Guardian behavior that spawns `managed_worker` as a child and publishes its reference.
pub fn worker_guardian(
  log: Arc<Mutex<Vec<String>>>,
  worker_slot: Arc<Mutex<Option<ActorRef<WorkerCommand>>>>,
) -> Behavior<()> {
  Behaviors::setup(move |ctx| {
    let worker = ctx.spawn(managed_worker(Arc::clone(&log)), "worker");
    if let Ok(mut slot) = worker_slot.lock() {
      *slot = Some(worker);
    }
    Behaviors::empty()
  })
}
