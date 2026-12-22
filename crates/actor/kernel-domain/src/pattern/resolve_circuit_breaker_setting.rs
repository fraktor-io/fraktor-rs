// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Fallback of one identified circuit breaker setting.

/// Chooses the ID's value, then the default section's value, then the
/// reference default (`CircuitBreakersRegistry.scala:72-84`).
pub fn resolve_circuit_breaker_setting<T>(named: Option<T>, default: Option<T>, reference: T) -> T {
  match named {
    | Some(value) => value,
    | None => match default {
      | Some(value) => value,
      | None => reference,
    },
  }
}
