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

//! Errors of a circuit breaker and of its settings.

mod circuit_breaker_error;
mod circuit_breaker_failure_error;
mod circuit_breaker_open_error;
mod circuit_breaker_refusal;
mod circuit_breaker_settings_error;

pub use circuit_breaker_error::CircuitBreakerError;
pub use circuit_breaker_failure_error::CircuitBreakerFailureError;
pub use circuit_breaker_open_error::CircuitBreakerOpenError;
pub use circuit_breaker_refusal::CircuitBreakerRefusal;
pub use circuit_breaker_settings_error::CircuitBreakerSettingsError;
