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

//! What becomes of a subscriber that arrives (`StreamLayout.scala:138-159`).

/// The answer to `subscribe`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriberArrival {
  /// It waits for the publisher.
  Keep,
  /// It gets the subscription that waits.
  Establish,
  /// The publisher has ended already, so the subscriber gets that end at once.
  End,
  /// There was another subscriber before it.
  Reject,
}
