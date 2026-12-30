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

//! Pure state transitions for ask, pipe-to, and circuit breakers, and of
//! the task that awaits an ask, and the checks of backoff options and
//! factors.

mod ask_awaiter;
mod ask_completion_action;
mod ask_lifecycle;
mod ask_outcome_kind;
mod ask_pipe_delivery;
mod awaiter_poll;
mod backoff_factor;
mod backoff_options_rejection;
mod backoff_reset_policy;
mod capped_exponential_backoff_nanos;
mod circuit_breaker_duration_millis;
mod circuit_breaker_failure_class;
mod circuit_breaker_machine;
mod circuit_breaker_phase;
pub mod detached;
mod reset_timeout_backoff;
mod resolve_circuit_breaker_setting;

#[cfg(test)]
mod ask_awaiter_test;

pub use ask_awaiter::AskAwaiter;
pub use ask_completion_action::AskCompletionAction;
pub use ask_lifecycle::AskLifecycle;
pub use ask_outcome_kind::AskOutcomeKind;
pub use ask_pipe_delivery::AskPipeDelivery;
pub use awaiter_poll::AwaiterPoll;
pub use backoff_factor::BackoffFactor;
pub use backoff_options_rejection::BackoffOptionsRejection;
pub use backoff_reset_policy::BackoffResetPolicy;
pub use capped_exponential_backoff_nanos::capped_exponential_backoff_nanos;
pub use circuit_breaker_duration_millis::circuit_breaker_duration_millis;
pub use circuit_breaker_failure_class::CircuitBreakerFailureClass;
pub use circuit_breaker_machine::CircuitBreakerMachine;
pub use circuit_breaker_phase::CircuitBreakerPhase;
pub use reset_timeout_backoff::ResetTimeoutBackoff;
pub use resolve_circuit_breaker_setting::resolve_circuit_breaker_setting;
