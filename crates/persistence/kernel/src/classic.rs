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

//! Classic `PersistentActor` (`Eventsourced`) hosted as a real `fraktor-actor` actor (#2798).

mod at_least_once_delivery_config;
mod command_context;
mod eventsourced_actor;
mod eventsourced_error;
mod failure_log;
mod internal_stash_overflow_strategy;
mod pending_handler_invocation;
mod persistent_actor_behavior;
mod recovery_context;
mod recovery_event;
mod recovery_timed_out_error;
mod runtime_state;
mod unconfirmed_warning;

pub use at_least_once_delivery_config::AtLeastOnceDeliveryConfig;
pub use command_context::CommandContext;
pub use eventsourced_actor::EventsourcedActor;
pub use eventsourced_error::EventsourcedError;
pub use internal_stash_overflow_strategy::InternalStashOverflowStrategy;
pub use persistent_actor_behavior::PersistentActorBehavior;
pub use recovery_context::RecoveryContext;
pub use recovery_event::RecoveryEvent;
pub use recovery_timed_out_error::RecoveryTimedOutError;
pub use unconfirmed_warning::UnconfirmedWarning;
