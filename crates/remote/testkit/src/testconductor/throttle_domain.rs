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

//! The decisions of the failure injector, without connections
//! (`ThrottlerTransportAdapter.scala:59-175`, `Player.scala:255-273`).

mod consumption;
mod direction;
mod throttle_mode;
mod token_bucket;

pub(super) use consumption::Consumption;
pub use direction::Direction;
pub use throttle_mode::ThrottleMode;
pub use token_bucket::TokenBucket;

#[cfg(test)]
#[path = "throttle_domain_test.rs"]
mod tests;
