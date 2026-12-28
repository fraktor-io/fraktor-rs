// SPDX-License-Identifier: Apache-2.0

//! Protocol for the typed graceful-stop coordinator.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::JobReply;

/// Command handled by the typed graceful-stop coordinator.
#[derive(Debug, Clone)]
pub enum CoordinatorCommand {
  /// Work item forwarded to the worker while running, or rejected while shutting down.
  Job {
    /// Recipient notified if the job is rejected during shutdown.
    reply_to: ActorRef<JobReply>,
  },
  /// Initiates graceful shutdown by stopping the worker first.
  Shutdown,
}
