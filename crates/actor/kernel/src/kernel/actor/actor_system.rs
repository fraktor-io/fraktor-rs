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
#[cfg(test)]
mod system_scheduler_drive_mbt_test;

mod actor_name_arg;
mod actor_name_arg_seal;
mod actor_system_value;
mod async_drive;
#[cfg(feature = "blocking-api")]
pub mod blocking;
pub mod configuration;
pub mod coordinated_shutdown;
mod dispatchers;
mod extension_reservation;
mod extensions;
mod function_refs;
mod guardians;
mod invalid_actor_system_name_error;
mod platform;
mod rejected_execution_error;
mod selection;
mod startup;
mod system_parts;
mod system_platform;
mod system_uid;
pub mod termination;
#[cfg(feature = "test-support")]
mod test_actor_calls;
mod weak_actor_system;

pub use actor_name_arg::ActorNameArg;
pub use actor_system_value::ActorSystem;
pub use async_drive::DriveControl;
pub(crate) use extensions::ExtensionRegistry;
pub use invalid_actor_system_name_error::InvalidActorSystemNameError;
pub use rejected_execution_error::RejectedExecutionError;
pub(crate) use system_parts::SystemParts;
pub(crate) use system_platform::SystemPlatform;
pub(crate) use system_uid::SystemUid;
pub use weak_actor_system::WeakActorSystem;
