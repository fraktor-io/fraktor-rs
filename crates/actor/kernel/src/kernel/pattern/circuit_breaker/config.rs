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

//! Settings of a circuit breaker and the configuration of identified breakers.

mod circuit_breaker_config;
mod circuit_breaker_settings;
mod circuit_breakers_config;

pub use circuit_breaker_config::CircuitBreakerConfig;
pub use circuit_breaker_settings::CircuitBreakerSettings;
pub use circuit_breakers_config::CircuitBreakersConfig;
