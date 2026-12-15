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
mod coordinated_shutdown_config;
mod coordinated_shutdown_error;
mod coordinated_shutdown_future;
mod coordinated_shutdown_id;
mod coordinated_shutdown_settings;
mod coordinated_shutdown_settings_error;
mod coordinated_shutdown_value;
mod jvm_exit_reason;
mod jvm_hook_wait;
mod process_exit_context;
mod reason;
mod shutdown_hook_handle;
mod shutdown_phase;
mod shutdown_phase_config;
mod shutdown_reason_override;
mod shutdown_task;
mod task_registry;
mod termination_watcher;
mod unknown_reason;

pub use actor_system_terminate_reason::ActorSystemTerminateReason;
pub use cluster_downing_reason::ClusterDowningReason;
pub use cluster_join_unsuccessful_reason::ClusterJoinUnsuccessfulReason;
pub use coordinated_shutdown_config::CoordinatedShutdownConfig;
pub use coordinated_shutdown_error::CoordinatedShutdownError;
pub use coordinated_shutdown_future::CoordinatedShutdownFuture;
pub use coordinated_shutdown_id::CoordinatedShutdownId;
pub use coordinated_shutdown_settings::CoordinatedShutdownSettings;
pub use coordinated_shutdown_settings_error::CoordinatedShutdownSettingsError;
pub use coordinated_shutdown_value::CoordinatedShutdown;
pub use jvm_exit_reason::JvmExitReason;
pub use reason::Reason;
pub use shutdown_phase::ShutdownPhase;
pub use shutdown_phase_config::ShutdownPhaseConfig;
pub use shutdown_reason_override::ShutdownReasonOverride;
pub use unknown_reason::UnknownReason;
