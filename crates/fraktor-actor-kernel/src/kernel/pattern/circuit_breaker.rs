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

mod call_settlement;
mod circuit_breaker_call;
mod circuit_breaker_config;
mod circuit_breaker_error;
mod circuit_breaker_exception;
mod circuit_breaker_listeners;
mod circuit_breaker_open_exception;
mod circuit_breaker_settings;
mod circuit_breaker_shared;
mod circuit_breaker_value;
mod circuit_breakers_config;
mod circuit_breakers_registry;
mod circuit_breakers_registry_id;
mod weak_circuit_breaker;

pub(crate) use call_settlement::CallSettlement;
pub use circuit_breaker_call::CircuitBreakerCall;
pub(crate) use circuit_breaker_call::{run_sync, DefineFailureFn};
pub use circuit_breaker_config::CircuitBreakerConfig;
pub use circuit_breaker_error::CircuitBreakerError;
pub use circuit_breaker_exception::CircuitBreakerException;
pub(crate) use circuit_breaker_listeners::{
  CallFn, CallListener, CircuitBreakerListeners, TransitionFn, TransitionListener,
};
pub use circuit_breaker_open_exception::CircuitBreakerOpenException;
pub use circuit_breaker_settings::CircuitBreakerSettings;
pub(crate) use circuit_breaker_shared::CircuitBreakerShared;
pub use circuit_breaker_value::CircuitBreaker;
pub use circuit_breakers_config::CircuitBreakersConfig;
pub use circuit_breakers_registry::CircuitBreakersRegistry;
pub use circuit_breakers_registry_id::CircuitBreakersRegistryId;
pub use weak_circuit_breaker::WeakCircuitBreaker;
