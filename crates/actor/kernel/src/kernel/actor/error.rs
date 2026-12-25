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
mod actor_initialization_exception;
mod actor_killed_exception;
mod configuration_exception;
mod illegal_argument_exception;
mod illegal_state_exception;
mod invalid_actor_name_exception;
mod invalid_message_exception;
mod stash_overflow_exception;
mod unsupported_operation_exception;

pub use actor_creation_error::ActorCreationError;
pub use actor_initialization_exception::ActorInitializationException;
pub use actor_killed_exception::ActorKilledException;
pub use configuration_exception::ConfigurationException;
pub use illegal_argument_exception::IllegalArgumentException;
pub use illegal_state_exception::IllegalStateException;
pub use invalid_actor_name_exception::InvalidActorNameException;
pub use invalid_message_exception::InvalidMessageException;
pub use stash_overflow_exception::StashOverflowException;
pub use unsupported_operation_exception::UnsupportedOperationException;
