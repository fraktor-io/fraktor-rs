// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor system value types.

mod actor_name_arg;
mod actor_name_arg_seal;
#[cfg(feature = "blocking-api")]
mod actor_system_blocking;
mod actor_system_dispatchers;
mod actor_system_extensions;
#[cfg(feature = "test-support")]
mod actor_system_fsm_timers;
mod actor_system_guardians;
mod actor_system_selection;
mod actor_system_startup;
mod actor_system_value;
mod async_drive;
mod configuration;
pub mod coordinated_shutdown;
mod extension_reservation;
mod fatal_error_settings;
mod invalid_actor_system_name_exception;
mod platform;
mod rejected_execution_exception;
mod settings;
mod shutdown_hooks_settings;
#[cfg(feature = "blocking-api")]
mod signal_waker;
mod system_platform;
mod system_uid;
mod terminate_and_run;
mod termination_failure;
mod termination_future;
#[cfg(feature = "blocking-api")]
mod termination_wait_error;
#[cfg(feature = "blocking-api")]
mod wait_deadline;
#[cfg(feature = "blocking-api")]
mod wait_drivers;
mod weak_actor_system;

pub use actor_name_arg::ActorNameArg;
pub(crate) use actor_system_extensions::ExtensionRegistry;
pub use actor_system_value::ActorSystem;
pub use async_drive::DriveControl;
pub use fatal_error_settings::FatalErrorSettings;
pub use invalid_actor_system_name_exception::InvalidActorSystemNameException;
pub use rejected_execution_exception::RejectedExecutionException;
pub use settings::Settings;
pub use shutdown_hooks_settings::ShutdownHooksSettings;
#[cfg(feature = "blocking-api")]
pub(crate) use signal_waker::SignalWaker;
pub(crate) use system_platform::SystemPlatform;
pub(crate) use system_uid::SystemUid;
pub use termination_failure::TerminationFailure;
pub use termination_future::TerminationFuture;
pub(crate) use termination_future::TerminationOutcome;
#[cfg(feature = "blocking-api")]
pub use termination_wait_error::TerminationWaitError;
#[cfg(feature = "blocking-api")]
pub(crate) use wait_deadline::WaitDeadline;
#[cfg(feature = "blocking-api")]
pub(crate) use wait_drivers::WaitDrivers;
pub use weak_actor_system::WeakActorSystem;
