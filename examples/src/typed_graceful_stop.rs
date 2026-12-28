// SPDX-License-Identifier: Apache-2.0

//! A typed coordinator that stops its worker first and itself once the worker has terminated.

mod coordinator_command;
mod job_reply;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};

pub use coordinator_command::CoordinatorCommand;
pub use job_reply::JobReply;

fn cruncher() -> Behavior<&'static str> {
  Behaviors::receive_message(|_| Behaviors::same())
}

fn shutting_down(worker: ActorRef<&'static str>) -> Behavior<CoordinatorCommand> {
  Behaviors::receive_with_signal(
    |_ctx, command| match command {
      | CoordinatorCommand::Job { reply_to } => {
        reply_to.tell(JobReply::ServiceUnavailable);
        Behaviors::same()
      },
      | CoordinatorCommand::Shutdown => Behaviors::same(),
    },
    move |_ctx, signal| match signal {
      | Signal::Terminated(terminated) if *terminated.actor_ref() == worker => Behaviors::stopped(),
      | _ => Behaviors::unhandled(),
    },
  )
}

fn running(worker: ActorRef<&'static str>) -> Behavior<CoordinatorCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | CoordinatorCommand::Job { .. } => {
      worker.tell("crunch");
      Behaviors::same()
    },
    | CoordinatorCommand::Shutdown => {
      ctx.stop(&worker);
      shutting_down(worker.clone())
    },
  })
}

/// Spawns and watches a worker child, forwards jobs while running, rejects jobs after
/// [`CoordinatorCommand::Shutdown`], and stops itself when the worker's `Terminated` arrives.
pub fn coordinator() -> Behavior<CoordinatorCommand> {
  Behaviors::setup(|ctx| {
    let worker = ctx.spawn(cruncher(), "worker");
    ctx.watch(&worker);
    running(worker)
  })
}

/// Coordinator that ignores [`CoordinatorCommand::Shutdown`], used as a timeout negative control.
pub fn stubborn_coordinator() -> Behavior<CoordinatorCommand> {
  Behaviors::receive_message(|_| Behaviors::same())
}
