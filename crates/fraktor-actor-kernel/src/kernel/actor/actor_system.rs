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

#[cfg(test)]
mod actor_system_name_pbt_test;

mod actor_name_arg;
mod actor_name_arg_seal;
mod actor_system_value;
mod async_drive;
#[cfg(feature = "blocking-api")]
pub mod blocking;
mod configuration;
pub mod coordinated_shutdown;
mod dispatchers;
mod extension_reservation;
mod extensions;
mod fatal_error_settings;
#[cfg(feature = "test-support")]
mod fsm_timers;
mod guardians;
mod invalid_actor_system_name_exception;
mod platform;
mod rejected_execution_exception;
mod selection;
mod settings;
mod shutdown_hooks_settings;
mod startup;
mod system_platform;
mod system_uid;
mod terminate_and_run;
mod termination_failure;
mod termination_future;
mod weak_actor_system;

pub use actor_name_arg::ActorNameArg;
pub use actor_system_value::ActorSystem;
pub use async_drive::DriveControl;
pub(crate) use extensions::ExtensionRegistry;
pub use fatal_error_settings::FatalErrorSettings;
pub use invalid_actor_system_name_exception::InvalidActorSystemNameException;
pub use rejected_execution_exception::RejectedExecutionException;
pub use settings::Settings;
pub use shutdown_hooks_settings::ShutdownHooksSettings;
pub(crate) use system_platform::SystemPlatform;
pub(crate) use system_uid::SystemUid;
pub use termination_failure::TerminationFailure;
pub use termination_future::TerminationFuture;
pub(crate) use termination_future::TerminationOutcome;
pub use weak_actor_system::WeakActorSystem;
