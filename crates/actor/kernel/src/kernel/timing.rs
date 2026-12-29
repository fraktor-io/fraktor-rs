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

//! Timeouts, duration formatting, rate-limiting token buckets, and a clock that a scheduler updates.
//!
//! Groups the timing-oriented modules ported from `org.apache.pekko.util`.

pub mod pretty_duration;
#[cfg_attr(
  not(test),
  expect(dead_code, reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)")
)]
mod scheduled_clock;
pub mod timeout;
pub mod token_bucket;
