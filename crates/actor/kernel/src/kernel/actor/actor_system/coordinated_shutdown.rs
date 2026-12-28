// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The coordinated shutdown of an actor system: its settings, its reasons,
//! and the tasks it runs phase by phase.

mod actor_system_terminate_reason;
mod cluster_downing_reason;
mod cluster_join_unsuccessful_reason;
mod coordinated_shutdown_error;
mod coordinated_shutdown_future;
mod coordinated_shutdown_id;
mod coordinated_shutdown_value;
mod jvm_exit_reason;
mod jvm_hook_wait;
mod phase_run;
mod process_exit_context;
mod reason;
pub mod settings;
mod shutdown_hook_handle;
mod shutdown_phase;
mod shutdown_phase_config;
mod shutdown_reason_override;
mod task;
mod unknown_reason;

pub use actor_system_terminate_reason::ActorSystemTerminateReason;
pub use cluster_downing_reason::ClusterDowningReason;
pub use cluster_join_unsuccessful_reason::ClusterJoinUnsuccessfulReason;
pub use coordinated_shutdown_error::CoordinatedShutdownError;
pub use coordinated_shutdown_future::CoordinatedShutdownFuture;
pub use coordinated_shutdown_id::CoordinatedShutdownId;
pub use jvm_exit_reason::JvmExitReason;
pub use reason::Reason;
pub use shutdown_phase::ShutdownPhase;
pub use shutdown_phase_config::ShutdownPhaseConfig;
pub use shutdown_reason_override::ShutdownReasonOverride;
pub use unknown_reason::UnknownReason;

use crate::kernel::sync::Arc;
use coordinated_shutdown_value::Shared;

/// Runs the tasks registered in the phases of a shutdown, phase by phase.
///
/// Mirrors `org.apache.pekko.actor.CoordinatedShutdown`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:385-959`)
/// for the registration of tasks and the run of the phases. The extension
/// [`CoordinatedShutdownId`] creates it from the
/// [`CoordinatedShutdownSettings`](settings::CoordinatedShutdownSettings) of the system's setup.
///
/// A task is a function that returns a future. The tasks of a phase start
/// when the phase starts, and the next phase starts when all of them have
/// ended, or when the phase times out. A task that captures the coordinated
/// shutdown to add or cancel tasks should hold a [`Weak`](alloc::sync::Weak) reference: the
/// shutdown owns its tasks until they start.
///
/// A wake of a task's future queues its poll and dispatches the drive on
/// the shutdown's executor (the system's internal dispatcher), so a waker
/// never polls the future synchronously on the waking thread. A panic
/// in a task's function or future is the failure of the task, as an
/// exception is in the original, when the execution host catches panics (a
/// host on the standard library does). On a host that catches nothing, the
/// panic unwinds to the caller that drove the run, the task never ends, and
/// its phase ends at its timeout.
pub struct CoordinatedShutdown {
  shared: Arc<Shared>,
}
