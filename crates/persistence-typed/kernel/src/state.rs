// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Aggregates that keep one durable state instead of events.
//!
//! [`StateSourcedEffector`] is an original design of this project. It goes through the same phases as
//! `DurableStateBehavior.scala` of Apache Pekko v2.0.0 (`RequestingRecoveryPermit` -> `Recovering` ->
//! `Running`), but inside the aggregate's own actor. The store is called from that actor, and its
//! answers come back as messages.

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
