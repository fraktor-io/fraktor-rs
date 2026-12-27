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

//! Aggregates that keep one durable state instead of events (`DurableStateBehavior.scala`).
//!
//! A [`StateSourcedEffector`] runs the three behaviors of Apache Pekko v2.0.0
//! (`RequestingRecoveryPermit` -> `Recovering` -> `Running`) inside the aggregate's own actor. The
//! store is called from that actor, and its answers come back as messages.

mod durable_state_signal;
mod durable_state_store_error;
mod internal;
mod state_effector_signal;
mod state_query;
mod state_sourced_effector;
mod state_sourced_effector_config;

pub use durable_state_signal::DurableStateSignal;
pub use durable_state_store_error::DurableStateStoreError;
pub use state_effector_signal::StateEffectorSignal;
#[doc(hidden)]
pub use state_query::StateQuery;
pub use state_sourced_effector::StateSourcedEffector;
pub use state_sourced_effector_config::StateSourcedEffectorConfig;
