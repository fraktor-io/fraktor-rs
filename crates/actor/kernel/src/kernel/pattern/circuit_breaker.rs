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

//! The classic circuit breaker.
//!
//! Mirrors `org.apache.pekko.pattern.CircuitBreaker` for Rust futures and
//! synchronous calls. The state machine lives in
//! `fraktor_actor_kernel_domain::pattern`; this module runs its timers on a
//! [`Scheduler`](crate::kernel::actor::scheduler::Scheduler) and its listeners
//! on a [`TaskExecutor`](crate::kernel::actor::scheduler::TaskExecutor).

mod breakers_config;
mod call;
mod call_settlement;
mod config;
mod error;
mod failure_error;
mod listeners;
mod open_error;
mod registry;
mod registry_id;
mod settings;
mod settings_error;
mod shared;
mod value;
mod weak_circuit_breaker;

pub use breakers_config::CircuitBreakersConfig;
pub use call::CircuitBreakerCall;
pub(crate) use call::{run_sync, DefineFailureFn};
pub(crate) use call_settlement::CallSettlement;
pub use config::CircuitBreakerConfig;
pub use error::CircuitBreakerError;
pub use failure_error::CircuitBreakerFailureError;
pub(crate) use listeners::{CallFn, CallListener, CircuitBreakerListeners, TransitionFn, TransitionListener};
pub use open_error::CircuitBreakerOpenError;
pub use registry::CircuitBreakersRegistry;
pub use registry_id::CircuitBreakersRegistryId;
pub use settings::CircuitBreakerSettings;
pub use settings_error::CircuitBreakerSettingsError;
pub(crate) use shared::CircuitBreakerShared;
pub use value::CircuitBreaker;
pub use weak_circuit_breaker::WeakCircuitBreaker;
