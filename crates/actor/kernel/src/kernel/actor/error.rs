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
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Errors and exceptions raised by actor creation, messaging, and stashing.

mod actor_creation_error;
mod actor_initialization_error;
mod actor_killed_error;
mod actor_spawn_error;
mod configuration_error;
mod foreign_function_ref_error;
mod fsm_initialization_error;
mod function_ref_error;
mod illegal_state_error;
mod invalid_actor_name_error;
mod invalid_message_error;
mod stash_error;
mod stash_overflow_error;
mod unregistered_state_error;
mod unsupported_operation_error;
mod watch_message_mismatch_error;

#[cfg(test)]
#[path = "error_test.rs"]
mod tests;

pub use actor_creation_error::ActorCreationError;
pub use actor_initialization_error::ActorInitializationError;
pub use actor_killed_error::ActorKilledError;
pub use actor_spawn_error::ActorSpawnError;
pub use configuration_error::ConfigurationError;
pub use foreign_function_ref_error::ForeignFunctionRefError;
pub use fsm_initialization_error::FsmInitializationError;
pub use function_ref_error::FunctionRefError;
pub use illegal_state_error::IllegalStateError;
pub use invalid_actor_name_error::InvalidActorNameError;
pub use invalid_message_error::InvalidMessageError;
pub use stash_error::StashError;
pub use stash_overflow_error::StashOverflowError;
pub use unregistered_state_error::UnregisteredStateError;
pub use unsupported_operation_error::UnsupportedOperationError;
pub use watch_message_mismatch_error::WatchMessageMismatchError;
