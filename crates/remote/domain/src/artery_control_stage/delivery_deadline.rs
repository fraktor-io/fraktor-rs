// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Delivery timeout on the monotonic nanosecond clock (SystemMessageDelivery.scala:295-300).

/// Gives up only when a message is pending and the elapsed time strictly exceeds the limit.
#[must_use]
pub const fn delivery_expired(pending: bool, elapsed: i64, limit: i64) -> bool {
  pending && elapsed > limit
}
