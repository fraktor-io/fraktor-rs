// SPDX-License-Identifier: Apache-2.0

//! Protocol for the worker stopped by `CoordinatedShutdown::add_actor_termination_task`.

/// Command handled by the typed managed worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerCommand {
  /// Instructs the worker to stop cleanly during the `service-unbind` phase.
  Stop,
}
